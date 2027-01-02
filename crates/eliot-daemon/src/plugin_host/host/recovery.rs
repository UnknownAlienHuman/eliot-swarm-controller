use super::*;

#[cfg(any(windows, target_os = "linux"))]
struct AdoptableAgent {
    agent: Agent,
    start: Command,
    child: OwnedChild,
    endpoint: PluginEndpoint,
    messages: RuntimeInbox,
    event_task: tokio::task::JoinHandle<()>,
    capture: StderrCapture,
    agent_token: String,
    credential: String,
    native_scope: String,
    native_ref: String,
}

pub(super) async fn open_runtime_journal(
    data_root: &Path,
    binding: eliot_plugin::peer::journal::Binding,
    create: bool,
) -> Result<Option<eliot_plugin::peer::journal::Journal>> {
    let path = binding.path(&data_root.join("plugins"))?;
    eliot_plugin::peer::journal::Journal::open(path, binding, create).await
}

pub(super) enum AgentSourceReplay {
    ProducerUnsettled,
    ProducerExited,
    RestartSeal,
}

pub(super) async fn replay_agent_source(
    host: &HostState,
    agent_id: &str,
    generation: i64,
    replay: AgentSourceReplay,
) -> Result<bool> {
    use eliot_plugin::peer::journal::{Batch, Binding};
    let producer_exited = !matches!(replay, AgentSourceReplay::ProducerUnsettled);
    let restart_seal = matches!(replay, AgentSourceReplay::RestartSeal);
    let missing_journal = || {
        Error::new(
            ErrorCode::SourceIntegrity,
            format!(
                "Agent {agent_id} generation {generation} has no readable restart source journal"
            ),
        )
    };
    let start = {
        let store = host.store.readers().snapshot()?;
        let start = store.generation_start_command(agent_id, generation)?;
        if restart_seal
            && start.is_none()
            && store
                .list_source_states(agent_id, generation)?
                .iter()
                .any(|row| {
                    !matches!(
                        row["source"].as_str(),
                        Some("daemon" | "os" | "git" | "workspace_process")
                    )
                })
        {
            return Err(missing_journal());
        }
        start
    };
    let Some(start) = start else {
        return Ok(true);
    };
    let binding = Binding {
        scope: ExecutionScope::AgentGeneration {
            agent_id: agent_id.to_owned(),
            generation,
        },
        start_op_id: start.id,
        start_rev: None,
    };
    let result = async {
        let Some(journal) = open_runtime_journal(&host.data_root, binding.clone(), false).await?
        else {
            return if restart_seal {
                Err(missing_journal())
            } else {
                Ok(true)
            };
        };
        let mut retained = false;
        for (frame, digest, batch) in journal.pending().await? {
            let (batch, refused) = match batch {
                Batch::Agent { batch, refused } => (batch, refused),
                Batch::Child { batch, .. } => {
                    if producer_exited {
                        match replay_exited_child_frame(host, (agent_id, generation), batch).await?
                        {
                            Some(ack) => journal.ack(frame, digest, &ack).await?,
                            None => journal.reject(frame, digest).await?,
                        }
                    } else {
                        retained = true;
                    }
                    continue;
                }
                Batch::Task(_) => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Agent journal contains an unrelated source",
                    ));
                }
            };
            let batch = match journal.pending_source_owner(frame, digest).await? {
                Some(true) => {
                    if !producer_exited {
                        retained = true;
                        continue;
                    }
                    prepare_agent_source_frame(host, agent_id, batch).await?
                }
                Some(false) => {
                    eliot_store::PreparedSourceBatch::from_source_journal(batch, refused)?
                }
                None => {
                    // A live producer may have appended more since the snapshot.
                    retained |= !producer_exited;
                    continue;
                }
            };
            let diagnostic_only = producer_exited
                && batch
                    .as_batch()
                    .events
                    .iter()
                    .all(|event| event.kind == eliot_core::UNCLASSIFIED_NATIVE_EVENT);
            let commit = host.store.write(|s, now| s.put_batch(batch, now));
            match commit {
                Ok(commit) => {
                    host.bus.publish(&commit.events);
                    journal.ack(frame, digest, &commit.ack).await?;
                }
                Err(error)
                    if diagnostic_only
                        && error.failure_where.as_deref()
                            == Some(eliot_store::CLOSED_SOURCE_BATCH_LOCATION) =>
                {
                    // The Store verified the batch binding and refused new input
                    // on the closed source. Retain the original rejected frame.
                    journal.reject(frame, digest).await?;
                }
                Err(error) => return Err(error),
            }
        }
        if retained {
            return Ok(false);
        }
        host.store
            .write(|s, now| s.sync_runtime_journal_wait(&binding.scope, false, now))?;
        Ok(true)
    }
    .await;
    if !restart_seal
        && let Err(error) = &result
        && !error.is_persistence_failure()
        && let Ok(path) = binding.path(&host.data_root.join("plugins"))
    {
        set_aside(&path);
        crate::logging::record(
            &SecretPolicy::new(host.secrets.lock_recover().iter()),
            "daemon.journal_interrupted",
            &[("agent", agent_id)],
            Some(error),
        );
        if producer_exited {
            return Ok(true);
        }
    }
    result
}

async fn prepare_agent_source_frame(
    host: &HostState,
    producer: &str,
    mut batch: SourceBatch,
) -> Result<eliot_store::PreparedSourceBatch> {
    let agent = host
        .store
        .read(|snapshot| snapshot.get_agent(producer))?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Runtime journal's Agent is no longer retained",
            )
        })?;
    let policy = CommandGuardPolicy::from_profile(&agent.profile_snapshot)?;
    let secrets = host
        .secrets
        .lock_recover()
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    source_intake::apply_command_guard(&mut batch, &policy, &secrets)?;
    eliot_store::PreparedSourceBatch::new(batch, &secrets)
}

/// An exited child producer cannot supply a replacement for a refused frame.
/// Preserve its receipt if it committed, otherwise record lost coverage before
/// settling the journal. Store failures with an unknown outcome stay pending.
async fn replay_exited_child_frame(
    host: &HostState,
    producer: (&str, i64),
    batch: SourceBatch,
) -> Result<Option<BatchAck>> {
    let child_id = batch.agent_id.clone();
    let child_generation = batch.generation;
    let source = batch.source.clone();
    let prepared = prepare_agent_source_frame(host, producer.0, batch).await;
    let mut store = host.store.admission().await;

    let attempt = match prepared {
        Ok(prepared) => {
            if let Some(ack) = store
                .read()?
                .restore_agent_source_ack(&prepared, Some(producer))?
            {
                return Ok(Some(ack));
            }
            store.write(|s, now| s.put_native_child_batch(producer.0, producer.1, prepared, now))
        }
        Err(error) => Err(error),
    };
    match attempt {
        Ok(commit) => {
            host.bus.publish(&commit.events);
            Ok(Some(commit.ack))
        }
        Err(error)
            if error.failure_where.as_deref()
                == Some(eliot_store::CLOSED_SOURCE_BATCH_LOCATION) =>
        {
            Ok(None)
        }
        Err(error)
            if !error.is_persistence_failure()
                && matches!(
                    error.code,
                    ErrorCode::Invalid
                        | ErrorCode::Unsupported
                        | ErrorCode::SourceIntegrity
                        | ErrorCode::SecretInPayload
                        | ErrorCode::FrameTooLarge
                        | ErrorCode::BadState
                        | ErrorCode::NotAllowed
                        | ErrorCode::StaleGeneration
                ) =>
        {
            let events = store.write(|s, now| {
                s.record_unreplayable_child_gap(
                    producer,
                    (&child_id, child_generation),
                    &source,
                    now,
                )
            })?;
            host.bus.publish(&events);
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

// A rollback can leave a journal whose start isn't in the restored database.
// Keep its frames together, outside the paths used for replay and adoption.
fn set_aside(path: &Path) {
    let Some(parent) = path.parent() else { return };
    let folder = parent.join("interrupted");
    if let Err(error) = crate::platform::data_dir::ensure_private_root(&folder) {
        crate::logging::record(
            &SecretPolicy::default(),
            "daemon.journal_move_failed",
            &[],
            Some(&error),
        );
        return;
    }
    for part in 0.. {
        let file = if part == 0 {
            path.to_owned()
        } else {
            path.with_added_extension(part.to_string())
        };
        let Some(name) = file.file_name() else { break };
        if let Err(error) = std::fs::rename(&file, folder.join(name)) {
            if error.kind() != std::io::ErrorKind::NotFound {
                crate::logging::record(
                    &SecretPolicy::default(),
                    "daemon.journal_move_failed",
                    &[],
                    Some(&Error::new(ErrorCode::PlatformIo, error.to_string())),
                );
            }
            break;
        }
    }
}

fn separate_unmatched_journals(plugins: &Path, store: &eliot_store::Store) {
    use eliot_plugin::peer::journal::Binding;
    let Ok(entries) = std::fs::read_dir(plugins) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.starts_with("runtime-") || !name.ends_with(".journal") {
            continue;
        }
        let Ok(mut file) = std::fs::File::open(&path) else {
            continue;
        };
        let binding = Binding::read(&mut file);
        drop(file);
        let matches = match binding {
            Ok(ref b) => {
                let ExecutionScope::AgentGeneration {
                    agent_id,
                    generation,
                } = &b.scope
                else {
                    continue;
                };
                let Ok(start) = store.generation_start_command(agent_id, *generation) else {
                    continue;
                };
                start.is_some_and(|s| s.id == b.start_op_id)
                    && b.path(plugins).is_ok_and(|p| p == path)
            }
            Err(_) => false,
        };
        if !matches {
            set_aside(&path);
        }
    }
}

impl PluginHost {
    // Read after replay: most sends already have a durable turn.started.
    async fn restart_session(
        &self,
        id: &str,
        client: Option<(PluginClient, String)>,
    ) -> Result<Option<eliot_store::RestartSession>> {
        use eliot_store::RestartSession;
        let (agent, send, command_id) = {
            let store = self.state.store.readers().snapshot()?;
            let Some(agent) = store.get_agent(id)? else {
                return Ok(None);
            };
            if client.is_none()
                && let Some(turn) = &agent.active_turn
            {
                let command = store.turn_command_id(id, agent.generation, turn)?;
                (agent, None, command)
            } else {
                let Some(command) = store.dispatched_send(&agent)? else {
                    return Ok(None);
                };
                (agent, Some(command.clone()), Some(command))
            }
        };
        // A live Runtime owns turn.started and the rest of its stream. Ask
        // about the session (the start ID), not an as-yet unbound command.
        if let Some((client, start)) = client
            && let Some(command) = command_id
        {
            let params = json!({"agent_id":id, "generation":agent.generation,
                "command_id":start,"turn_id":null});
            let Ok(snapshot) = client.runtime_call("agent.snapshot", params).await else {
                return Ok(None);
            };
            return Ok(
                if matches!(snapshot["state"].as_str(), Some("busy" | "waiting"))
                    || snapshot["active_turn"].is_string()
                    || snapshot["last_turn"]["command_id"] == command
                {
                    Some(RestartSession::LiveSend(command))
                } else if snapshot["state"] == "idle" {
                    Some(RestartSession::MissingSend(command))
                } else {
                    None
                },
            );
        }
        if !HarnessCapabilities::of(&agent.harness).turn_history_readback {
            return Ok(None);
        }
        let Ok(turn) = self.session_history(&agent, send).await else {
            return Ok(None);
        };
        let Some(turn_id) = turn["turn_id"]
            .as_str()
            .map(str::to_owned)
            .or(agent.active_turn)
        else {
            return Ok(command_id.map(RestartSession::MissingSend));
        };
        let outcome = turn["outcome"]
            .as_str()
            .and_then(eliot_core::TurnOutcome::parse)
            .unwrap_or(eliot_core::TurnOutcome::Interrupted);
        let policy = SecretPolicy::new(self.state.secrets.lock_recover().iter());
        let final_text = turn["final_text"]
            .as_str()
            .map(|text| policy.redact_text(text));
        Ok(Some(RestartSession::Turn {
            agent: id.to_owned(),
            command_id,
            turn_id,
            outcome,
            final_text,
        }))
    }

    /// Ordinary Agent batches are journaled by the authenticated daemon-side
    /// transport. The new daemon has the writer lock, and must finish that
    /// work before the Store closes the old generation's native sources.
    pub(crate) async fn recover_agent_journals(&self) -> Result<Vec<eliot_core::Event>> {
        let plugins = self.state.data_root.join("plugins");
        let readers = self.state.store.readers().clone();
        let _ = tokio::task::spawn_blocking(move || {
            if let Ok(store) = readers.snapshot() {
                separate_unmatched_journals(&plugins, &store);
            }
        })
        .await;
        let mut after = None;
        let mut sessions = Vec::new();
        #[cfg(any(windows, target_os = "linux"))]
        let mut attachments = Vec::new();
        #[cfg(any(windows, target_os = "linux"))]
        let mut readbacks = Vec::new();
        #[cfg(not(any(windows, target_os = "linux")))]
        let readbacks = [];
        loop {
            let (agents, _) = self
                .state
                .store
                .read(|snapshot| snapshot.list_agents(after.as_deref(), 64))?;
            if agents.is_empty() {
                break;
            }
            after = agents.last().map(|agent| agent.id.clone());
            for agent in agents {
                if agent.observe_only || agent.generation == 0 {
                    continue;
                }
                // Restart custody owns the final replay for these producers.
                // Replaying a closed source as live can reject a pending tail.
                #[cfg(any(windows, target_os = "linux"))]
                if matches!(agent.state, AgentState::Lost | AgentState::Stopped)
                    && self.state.store.read(|snapshot| {
                        snapshot.holds_generation_capacity(&agent.id, agent.generation)
                    })?
                {
                    continue;
                }
                let source = replay_agent_source(
                    &self.state,
                    &agent.id,
                    agent.generation,
                    AgentSourceReplay::ProducerUnsettled,
                )
                .await;
                if let Err(error) = &source
                    && error.is_persistence_failure()
                {
                    return Err(error.clone());
                }
                let mut client = None;
                #[cfg(any(windows, target_os = "linux"))]
                if self.detached_runtime_enabled(&agent.harness)
                    && matches!(
                        agent.state,
                        AgentState::Idle
                            | AgentState::Busy
                            | AgentState::Waiting
                            | AgentState::Starting
                    )
                {
                    let adoption = match &source {
                        Ok(_) => self.agent_adoption(&agent).await,
                        Err(error) => Err(error.clone()),
                    };
                    let outcome = match adoption {
                        Ok(attachment) => {
                            let proof = eliot_store::RuntimeReadback::Verified {
                                start_op_id: attachment.start.id.clone(),
                                process: attachment.child.root_process_identity()?,
                                native_scope: attachment.native_scope.clone(),
                                native_ref: attachment.native_ref.clone(),
                            };
                            client = Some((
                                attachment.endpoint.client.clone(),
                                attachment.start.id.clone(),
                            ));
                            attachments.push(attachment);
                            proof
                        }
                        Err(error) => {
                            let retired = self
                                .stop_recorded_agent_runtime(&agent, RecordedStop::Refused)
                                .await?;
                            if error.code != ErrorCode::ProcessGone || !retired {
                                crate::logging::record(
                                    &SecretPolicy::new(self.state.secrets.lock_recover().iter()),
                                    "daemon.runtime_adoption_refused",
                                    &[
                                        ("agent", &agent.id),
                                        ("generation", &agent.generation.to_string()),
                                    ],
                                    Some(&error),
                                );
                            }
                            let reason = match error.code {
                                ErrorCode::ProcessGone => "The recorded Runtime already exited",
                                ErrorCode::ProcessCustodyUnrecorded => {
                                    "The original start has no exact retained Runtime process identity"
                                }
                                ErrorCode::SourceIntegrity => {
                                    "Chat interrupted: the session journal does not match the database. Resume the chat to continue"
                                }
                                ErrorCode::ProcessIdentity | ErrorCode::ScopeMismatch => {
                                    "The Runtime connection did not prove its original start and process identity"
                                }
                                ErrorCode::NativeReadback => {
                                    "The original native session could not be read back"
                                }
                                _ => {
                                    "The authenticated Runtime attachment could not be reestablished"
                                }
                            };
                            eliot_store::RuntimeReadback::Refused(reason)
                        }
                    };
                    readbacks.push(eliot_store::AgentRuntimeReadback {
                        agent: agent.id.clone(),
                        generation: agent.generation,
                        outcome,
                    });
                }
                if source.is_ok()
                    && matches!(
                        agent.state,
                        AgentState::Idle | AgentState::Busy | AgentState::Waiting
                    )
                    && let Some(session) = self.restart_session(&agent.id, client).await?
                {
                    sessions.push(session);
                }
            }
        }
        let events = self
            .state
            .store
            .write(|s, now| s.recover_on_restart(&readbacks, &sessions, now))?;
        #[cfg(any(windows, target_os = "linux"))]
        for attachment in attachments {
            if events.iter().any(|event| {
                event.kind == "agent.runtime_adopted"
                    && event.agent.as_deref() == Some(attachment.agent.id.as_str())
                    && event.generation == Some(attachment.agent.generation)
            }) {
                self.install_adopted_agent(attachment).await?;
            } else {
                self.stop_recorded_agent_runtime(&attachment.agent, RecordedStop::Refused)
                    .await?;
            }
        }
        Ok(events)
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(super) async fn agent_plugin_identity(
        &self,
        agent: &Agent,
    ) -> Result<Option<ProcessIdentity>> {
        let owner = format!("agent:{}#{}", agent.id, agent.generation);
        let mut cursor = None;
        let mut process = None;
        loop {
            let page = self
                .state
                .store
                .read(|snapshot| snapshot.list_processes(&owner, cursor.as_ref(), 128))?;
            for record in &page {
                if record.role == "plugin"
                    && record.state != eliot_core::ProcessState::Exited
                    && let Some(previous) = process.replace(record.identity.clone())
                    && previous != record.identity
                {
                    let error = Error::new(
                        ErrorCode::ProcessIdentity,
                        "Retained Agent has more than one plugin root",
                    );
                    #[cfg(windows)]
                    let runtime = self
                        .detached_runtime_enabled(&agent.harness)
                        .then_some(&previous);
                    #[cfg(target_os = "linux")]
                    let runtime = [&previous, &record.identity]
                        .into_iter()
                        .find(|item| runtime_platform::is_retained_runtime(item));
                    if let Some(identity) = runtime {
                        let scope = ExecutionScope::AgentGeneration {
                            agent_id: agent.id.clone(),
                            generation: agent.generation,
                        };
                        self.report_runtime_custody(&scope, identity, &error)
                            .await?;
                    }
                    return Err(error);
                }
            }
            if page.len() < 128 {
                return Ok(process);
            }
            cursor = page.last().map(|record| record.identity.clone());
        }
    }

    #[cfg(any(windows, target_os = "linux"))]
    async fn agent_adoption(&self, agent: &Agent) -> Result<AdoptableAgent> {
        use eliot_plugin::peer::journal::Binding;
        let missing = || {
            Error::new(
                ErrorCode::ProcessCustodyUnrecorded,
                "No retained Agent start or Runtime process identity",
            )
        };
        let generation = agent.generation;
        let (start, namespace, agent_token) = {
            let store = self.state.store.readers().snapshot()?;
            let start = store
                .generation_start_command(&agent.id, generation)?
                .ok_or_else(missing)?;
            let namespace = store
                .process_custody_namespace(&agent.id, generation)?
                .ok_or_else(missing)?;
            #[cfg(windows)]
            crate::platform::custody::require_local_namespace(&store, Some(&namespace))?;
            let token = store
                .get_agent_token(&agent.id, generation)?
                .ok_or_else(missing)?;
            (start, namespace, token)
        };
        let identity = self
            .agent_plugin_identity(agent)
            .await?
            .ok_or_else(missing)?;
        let binding = Binding {
            scope: AgentKey {
                id: agent.id.clone(),
                generation,
            }
            .execution_scope(),
            start_op_id: start.id.clone(),
            start_rev: None,
        };
        let journal = open_runtime_journal(&self.state.data_root, binding.clone(), false)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "No journal for the retained Agent start",
                )
            })?;
        let bootstrap = self.runtime_bootstrap(
            binding.clone(),
            &namespace,
            &agent.id,
            generation,
            #[cfg(windows)]
            identity.host_boot_id.clone(),
        )?;
        #[cfg(target_os = "linux")]
        if !runtime_platform::is_retained_runtime(&identity) {
            return Err(missing());
        }
        #[cfg(windows)]
        let (stream, process) = bootstrap.attach(&identity, false).await?;
        #[cfg(target_os = "linux")]
        let stream = runtime_platform::attach(&bootstrap, &identity, false).await?;
        let (reader, writer) = tokio::io::split(stream);
        let connection = PluginConnection::new(reader, writer);
        let credential = bootstrap.source_credential();
        let (target_environment, _) = build_target_environment(
            &self.state.data_root,
            self.state.stand_store_root.as_deref(),
            agent,
            &agent_token,
            false,
        )?;
        let source_credentials = source_secret_snapshot(
            &agent.profile_snapshot,
            &Value::Object(target_environment),
            vec![
                self.state.owner_token.clone(),
                credential.clone(),
                agent_token.clone(),
            ],
        );
        let command_guard_policy = CommandGuardPolicy::from_profile(&agent.profile_snapshot)?;
        // A send may still be waiting for events.put. Serve the authenticated
        // stream before asking the same adapter for its start or session.
        let key = AgentKey {
            id: agent.id.clone(),
            generation,
        };
        let capture = eliot_plugin::spawn_stderr(
            tokio::io::empty(),
            Arc::new(SecretPolicy::new(source_credentials.iter())),
        );
        let endpoint = PluginEndpoint {
            client: connection.client(),
            journal,
            stderr: capture.view(),
            source_credentials,
        };
        let (messages, event_task) = self.install_agent(
            &key,
            connection,
            start.id.clone(),
            HashSet::new(),
            endpoint.clone(),
            credential.clone(),
            command_guard_policy,
        )?;
        let readback = read_runtime_start(&endpoint.client, &binding).await?;
        let native_ref = readback["native_ref"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let native_scope = readback["native_scope"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if agent.native_scope.as_deref() != Some(native_scope.as_str()) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Runtime native scope differs from its retained Agent",
            ));
        }
        if !self.state.store.read(|s| {
            s.matches_agent_runtime_start(
                &agent.id,
                generation,
                &start.id,
                &identity,
                (&native_scope, &native_ref),
            )
        })? {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Authenticated Agent Runtime differs from the retained start or native session",
            ));
        }
        let manifest = compatible_manifest(readback["manifest"].clone(), &agent.harness)?;
        Self::install_runtime_verbs(
            &Arc::downgrade(&self.state),
            &key,
            manifest.verbs.into_iter().collect(),
        )?;
        #[cfg(windows)]
        let child = OwnedChild::detached_runtime(process, bootstrap.job_name);
        #[cfg(target_os = "linux")]
        let child = OwnedChild::detached_runtime(identity, bootstrap.job_name)?;
        Ok(AdoptableAgent {
            agent: agent.clone(),
            start,
            child,
            endpoint,
            messages,
            event_task,
            capture,
            agent_token,
            credential,
            native_scope,
            native_ref,
        })
    }

    #[cfg(any(windows, target_os = "linux"))]
    async fn install_adopted_agent(&self, attachment: AdoptableAgent) -> Result<()> {
        let AdoptableAgent {
            agent,
            child,
            endpoint,
            messages,
            event_task,
            capture,
            agent_token,
            credential,
            ..
        } = attachment;
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        self.state.monitoring.adopt_generation(&agent).await?;
        let child = self
            .state
            .agent_custodies
            .register(&agent.id, child)
            .map_err(AgentSpawnError::into_error)?;
        self.state
            .monitoring
            .attach(&agent, child.observer()?)
            .await?;
        // As at launch, keep passed environment values local to this source.
        // A native store path is also metadata for the next Agent.
        self.state
            .secrets
            .lock_recover()
            .extend([agent_token.clone(), credential.clone()]);
        self.state
            .agent_credentials
            .lock_recover()
            .insert((key.id.clone(), key.generation), agent_token);
        let PluginEndpoint {
            client,
            journal,
            source_credentials,
            stderr,
        } = endpoint;
        let actor = actor::ReadyAgentActor {
            state: Arc::downgrade(&self.state),
            monitoring: self.state.monitoring.clone(),
            key: key.clone(),
            agent,
            journal,
            plugin_credential: credential,
            source_credentials,
            stderr,
        };
        let owner = tokio::spawn(async move {
            let _ = actor::run_runtime(Box::new(actor), Some(child), client, event_task, messages)
                .await;
            drop(capture);
        });
        adopt_source_reader(&self.state, &key, owner.abort_handle());
        Ok(())
    }
}

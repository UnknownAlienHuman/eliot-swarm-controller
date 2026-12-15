use super::*;
use crate::native::types::{
    NativeClientCapabilities, NativeClientInfo, NativeSessionResumeParams,
    NativeSessionResumeResult, NativeSessionStartParams, NativeSessionStartResult,
};
use eliot_core::TaskAttemptStartParams;
use eliot_plugin::AgentStartParams;
use eliot_plugin::session::{
    StartEffectiveReadback, StartRequestedPlan, ensure_fresh_start, register_native_process,
    start_effective_readback, start_ready_result, start_requested_plan,
};
use eliot_plugin::start_classification::{StartPoint, is_proven_no_effect, start_failure};

/// Native `initialize` client identifier. The installed host requires a
/// machine identifier (`^[a-z0-9_]+$`); the launch path and the read-only
/// model.list reader send the same value through [`native_initialize_params`].
pub(super) const NATIVE_CLIENT_INFO_NAME: &str = "eliot";

/// Shared native `initialize` params for the launch path and the read-only
/// model.list reader: identical client identity on both paths.
pub(super) fn native_initialize_params(
    observe_models: bool,
    extra_capability: Option<&str>,
) -> NativeInitializeParams {
    NativeInitializeParams {
        client_info: NativeClientInfo {
            name: NATIVE_CLIENT_INFO_NAME.to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            title: Some("Eliot".to_owned()),
        },
        // Eliot answers `userInput/request` through its answer/deny verbs;
        // `true` (the D-047 capable posture) has the host serve prompts
        // toward this client.
        capabilities: Some(NativeClientCapabilities {
            user_input_dialogs: Some(true),
            experimental_api: observe_models.then_some(true),
            requested_capabilities: observe_models.then(|| {
                std::iter::once("rawLog")
                    .chain(extra_capability)
                    .map(str::to_owned)
                    .collect()
            }),
        }),
    }
}

struct TaskStartup {
    params: TaskAttemptStartParams,
    source: RuntimeSource,
}

impl MusePlugin {
    pub(super) fn runtime_start_readback(&self, raw: &Value) -> Result<Value> {
        let binding: Binding = decode(raw, "Muse Runtime readback binding is invalid")?;
        if self.binding.as_ref() != Some(&binding) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Runtime readback differs from its original start binding",
            ));
        }
        let (Some(session), Some(initialized), Some(start)) =
            (&self.session, &self.initialized, &self.start_response)
        else {
            return Ok(Value::Null);
        };
        if session.phase == SessionPhase::Stopped {
            return Ok(Value::Null);
        }
        Ok(json!({
            "native_scope": start["native_scope"],
            "native_ref": start["native_ref"],
            "instance_dir": initialized.instance_dir,
            "manifest": muse_manifest().with_protocol(initialized.protocol),
        }))
    }

    pub(super) async fn runtime_source(&self) -> Result<Option<RuntimeSource>> {
        let Some(binding) = &self.binding else {
            return Ok(None);
        };
        let Some((root, daemon)) = self
            .initialized
            .as_ref()
            .and_then(|initialized| initialized.store_root.as_deref())
            .zip(self.daemon.clone())
        else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Runtime source binding is incomplete",
            ));
        };
        let journal = Journal::open(binding.path(Path::new(root))?, binding.clone(), false)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse Runtime source journal is missing",
                )
            })?;
        Ok(Some(RuntimeSource { journal, daemon }))
    }

    pub(super) async fn task_start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params: TaskAttemptStartParams = decode(raw, "Muse Task start params are invalid")?;
        params.validate()?;
        if self.binding.as_ref() != Some(&Binding::from(&params.scope)) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task start differs from its Runtime binding",
            ));
        }
        let digest = journal::digest(raw)?;
        if let Some(original) = self.original_start {
            if digest != original {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Muse Task start ID was reused with different input",
                ));
            }
            return self.start_response.clone().ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "Original Muse Task start outcome is unresolved",
                )
            });
        }
        let source = self.runtime_source().await?.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Task Runtime journal is missing",
            )
        })?;
        let root = Path::new(&params.task_data_root);
        let workspace = Path::new(&params.workspace);
        if !workspace.is_absolute()
            || !root.is_absolute()
            || self
                .initialized
                .as_ref()
                .and_then(|value| value.store_root.as_deref())
                .is_none_or(|value| !paths_equal(Path::new(value), &root.join("plugins")))
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task workspace or data root differs from its Runtime",
            ));
        }
        let task_scope = &params.scope;
        let mut start =
            AgentStartParams::new(&task_scope.task, task_scope.r#gen, &task_scope.op_id);
        start.profile = Some(params.profile.clone());
        start.workspace = Some(params.workspace.clone());
        start.target_environment = Some(params.target_environment.clone());
        start.deadlines = Some(params.deadlines);
        self.task = Some(task::TaskSession::new(task_scope.clone()));
        self.original_start = Some(digest);
        let peer = peer.clone().following(source.daemon.clone());
        let result = self
            .start_session(start, &peer, None, Some(TaskStartup { params, source }))
            .await?;
        if result["state"] != "ready" {
            let reason = result["reason"]
                .as_str()
                .unwrap_or("Muse Task start did not prove a ready native session");
            return Err(Error::new(ErrorCode::NativeReadback, reason));
        }
        let native =
            json!({"native_scope": result["native_scope"], "native_ref": result["native_ref"]});
        self.start_response = Some(native.clone());
        Ok(native)
    }

    pub(super) fn validate_start(&self, raw: &Value) -> Result<Value> {
        let params: AgentStartParams = decode(raw, "Muse agent.start params are invalid")?;
        params.validate()?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Muse",
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Muse"))?;
        start::prepare_profile(&params, initialized, false)?;
        Ok(serde_json::json!({"validated": true}))
    }

    fn fail_session_start(
        &mut self,
        params: &AgentStartParams,
        session: AgentSession,
        point: StartPoint,
        phase: &str,
        error: Error,
    ) -> Result<Value> {
        self.failed_start = Some(FailedStart);
        let native_ref = if is_proven_no_effect(point) {
            None
        } else {
            session
                .session_id
                .clone()
                .or_else(|| session.events.status().session_id)
        };
        start_failure(
            params,
            "muse",
            phase,
            point,
            session.native_client.diagnostic_error(error),
            native_ref
                .as_deref()
                .map(|reference| (session.native_scope.as_str(), reference)),
            session.native.pid(),
        )
    }

    fn fail_start_preparation(
        &mut self,
        params: &AgentStartParams,
        phase: &str,
        error: Error,
        native_pid: Option<u32>,
    ) -> Result<Value> {
        self.failed_start = Some(FailedStart);
        let point = if native_pid.is_some() {
            StartPoint::BeforeSession
        } else {
            StartPoint::BeforeSpawn
        }
        .with_transport(&error);
        start_failure(params, "muse", phase, point, error, None, native_pid)
    }

    pub(super) async fn start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params: AgentStartParams = decode(raw, "Muse agent.start params are invalid")?;
        if let Some(binding) = &self.binding {
            let offered = Binding {
                scope: ExecutionScope::AgentGeneration {
                    agent_id: params.agent_id.clone(),
                    generation: params.generation,
                },
                start_op_id: params.command_id.clone(),
                start_rev: None,
            };
            if binding != &offered {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Muse start differs from its Runtime binding",
                ));
            }
            let digest = journal::digest(raw)?;
            if let Some(original) = self.original_start {
                if original != digest {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Muse Runtime start ID was reused with different input",
                    ));
                }
                return self.start_response.clone().ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Original Muse Runtime start outcome is unresolved",
                    )
                });
            }
            self.original_start = Some(digest);
        }
        let source = self.runtime_source().await?;
        let peer = self.daemon.as_ref().map_or_else(
            || peer.clone(),
            |daemon| peer.clone().following(daemon.clone()),
        );
        let result = self.start_session(params, &peer, source, None).await?;
        if result["state"] == "ready" {
            self.start_response = Some(result.clone());
        }
        Ok(result)
    }

    async fn start_session(
        &mut self,
        params: AgentStartParams,
        peer: &PeerClient,
        source: Option<RuntimeSource>,
        task: Option<TaskStartup>,
    ) -> Result<Value> {
        ensure_fresh_start(
            self.session.is_some() || self.failed_start.is_some(),
            "Muse",
        )?;
        // Task Attempt generations can start at zero. `task_start` already
        // validates the exact Task scope before adapting it to these params.
        if task.is_none() {
            params.validate()?;
            validate_identity(
                &params.agent_id,
                params.generation,
                &params.command_id,
                "Muse",
            )?;
        }
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Muse"))?;
        // Profile validation runs before any spawn: zero native I/O exists,
        // so a refusal here is proven-no-effect (failed, never unknown).
        let start::PreparedStart {
            mut resume_subject,
            requested_model,
            requested_effort,
            requested_approval,
            requested_permissions,
            workspace,
            mut launch,
            mut secrets,
            model_hold_settings_path,
        } = match start::prepare_profile(&params, initialized, task.is_some()) {
            Ok(prepared) => prepared,
            Err(error) => {
                return self.fail_start_preparation(&params, "prepare", error, None);
            }
        };
        if let Some((sender, limits)) = self.deadlines.as_ref().zip(params.deadlines) {
            sender.send_replace(limits);
        }
        let skill_pointer = if let Some(task) = &task {
            // Inherit Muse's native MCP roster. The worker uses Swarm's CLI
            // with its explicit Attempt identity and issuing data directory.
            let attempt_environment = [
                ("ELIOT_HOME", task.params.task_data_root.as_str()),
                (
                    "ELIOT_TASK_CREDENTIAL",
                    task.params.task_credential.as_str(),
                ),
                (
                    "ELIOT_TASK_DATA_SCOPE",
                    task.params.task_data_scope.as_str(),
                ),
                ("ELIOT_SHELL_IDENTITY_DISABLED", "1"),
            ];
            launch
                .environment
                .extend(attempt_environment.map(|(key, value)| (key.into(), value.into())));
            secrets.push(task.params.task_credential.clone());
            resume_subject = task.params.native_session.as_ref().map(|session| {
                eliot_plugin::session::ResumeSubject {
                    native_scope: session.native_scope.clone(),
                    native_ref: session.native_ref.clone(),
                    retained_turn: None,
                    retained_turn_unknown: false,
                }
            });
            None
        } else {
            match start::skill_pointer(&params) {
                Ok(pointer) => Some(pointer),
                Err(error) => return self.fail_start_preparation(&params, "prepare", error, None),
            }
        };
        let policy = SecretPolicy::new(secrets.iter());
        let native = match NativeProcess::spawn_backpressured(launch.clone(), policy.clone()).await
        {
            Ok(native) => native,
            Err(error) => return self.fail_start_preparation(&params, "spawn", error, None),
        };
        let native_pid = native.pid();
        if task.is_none()
            && let Err(error) = register_native_process(
                peer,
                &initialized.credential,
                &params.agent_id,
                params.generation,
                native_pid,
                "Muse",
                "session host",
                "session",
                RPC_TIMEOUT,
            )
            .await
        {
            return self.fail_start_preparation(&params, "register", error, native_pid);
        }
        let workspace_proof = task
            .as_ref()
            .is_some_and(|task| task.params.verifies_adopted_workspace());
        let initialize = native_initialize_params(true, workspace_proof.then_some("userShell"));
        let mut host = match catalogue::CatalogueHost::from_started_native(native, initialize).await
        {
            Ok(host) => host,
            Err(error) => {
                return self.fail_start_preparation(&params, "catalogue", error, native_pid);
            }
        };
        if workspace_proof
            && !host
                .identity
                .granted_capabilities
                .iter()
                .any(|cap| cap == "userShell")
        {
            return self.fail_start_preparation(
                &params,
                "catalogue",
                Error::new(
                    ErrorCode::Unsupported,
                    "Muse did not grant the adopted workspace proof capability",
                ),
                native_pid,
            );
        }
        let mut refresh_pid = None;
        if task.is_none()
            && requested_model.is_none()
            && host.catalogue.models.is_empty()
            && let Err(error) = host
                .refresh_start_default(&launch, initialized, &params, peer, &mut refresh_pid)
                .await
        {
            return self.fail_start_preparation(
                &params,
                "catalogue_refresh",
                error,
                refresh_pid.or(native_pid),
            );
        }
        let initialized_native = match Self::validate_catalogue(
            &host,
            requested_model.as_deref(),
            requested_effort.as_deref(),
        ) {
            Ok(validated) => validated,
            Err(error) => {
                return self.fail_start_preparation(&params, "catalogue", error, native_pid);
            }
        };
        let resume_route = requested_model
            .as_deref()
            .filter(|model| resume_subject.is_some() && is_contributor_model(model))
            .map(|model| host.catalogue.selection(model));
        let task_source = task.as_ref().map(|task| {
            crate::events::task::TaskSource::new(
                task.params.scope.clone(),
                task.source.journal.clone(),
                task.source.daemon.clone(),
                peer.clone(),
                initialized.credential.clone(),
                policy.clone(),
            )
        });
        let mut session = match start::bind_owned_session(
            &params,
            host.native,
            crate::events::EventConfig {
                credential: initialized.credential.clone(),
                agent_id: params.agent_id.clone(),
                generation: params.generation,
                secrets,
                model_hold_settings_path,
                task: task_source,
            },
            skill_pointer,
            peer,
            source,
        ) {
            Ok(session) => session,
            Err(error) => return self.fail_start_preparation(&params, "bind", error, native_pid),
        };
        session.contributor_mode_forced =
            requested_model.as_deref().is_some_and(is_contributor_model);

        session.selected_effort = initialized_native.effort.clone();
        session.native_scope = initialized_native.scope;

        // A resume that continues a retained `unknown` turn replays that
        // turn's late native facts after the new host subscribes. Record
        // the turn id before any native read: turn-bearing frames buffer
        // until readiness, so those facts name expected history instead of
        // racing it.
        if let Some(turn_id) = resume_subject
            .as_ref()
            .filter(|subject| subject.retained_turn_unknown)
            .and_then(|subject| subject.retained_turn.clone())
        {
            session.events.retain_unknown_turn(turn_id).await;
        }

        if let Some(subject) = &resume_subject {
            if subject.native_scope != session.native_scope {
                return self.fail_session_start(
                    &params,
                    session,
                    StartPoint::NativeRefusalBeforeDispatch,
                    "resume_preflight",
                    Error::new(
                        ErrorCode::ProfileError,
                        "Muse resume subject is outside the authenticated native scope",
                    ),
                );
            }
            session.session_id = Some(subject.native_ref.clone());
            let preflight = if task.is_some() {
                verify_task_resume_preflight(&session.native_client, &subject.native_ref).await
            } else {
                verify_resume_preflight(
                    &session.native_client,
                    &subject.native_ref,
                    subject.retained_turn.as_deref(),
                    subject.retained_turn_unknown,
                )
                .await
            };
            if let Err(error) = preflight {
                let message = format!(
                    "Muse resume preflight failed before session/resume dispatch: {}",
                    error.message
                );
                // Only prerequisite reads ran; native session effects were not dispatched.
                let error = if error.code == ErrorCode::ProfileError {
                    error
                } else {
                    error.with_code(ErrorCode::NativeReadback)
                }
                .with_message(message);
                return self.fail_session_start(
                    &params,
                    session,
                    StartPoint::NativeRefusalBeforeDispatch,
                    "resume_preflight",
                    error,
                );
            }
        }

        // Params encoding runs before any dispatch: an (unreachable in
        // practice) encoding failure is still proven-no-effect.
        let native_operation = task
            .as_ref()
            .filter(|task| task.params.external_adoption && resume_subject.is_some())
            .map(|task| command_id_from_ulid(&task.params.scope.op_id))
            .transpose()
            .map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "Muse external adoption operation ID is not a ULID",
                )
            })?
            .unwrap_or_else(new_command_id);
        let adoption_workspace_root = task
            .as_ref()
            .filter(|_| workspace_proof && resume_subject.is_some())
            .map(|task| {
                Path::new(&task.params.workspace)
                    .canonicalize()
                    .map(|path| path.to_string_lossy().into_owned())
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse external Task workspace could not be canonicalized before resume",
                        )
                    })
            })
            .transpose()?;
        let fresh_native_ref = task
            .as_ref()
            .filter(|_| resume_subject.is_none())
            .map(|_| new_command_id());
        let (session_method, params_value) = if let Some(subject) = &resume_subject {
            let native_params = NativeSessionResumeParams {
                command_id: native_operation,
                session_id: subject.native_ref.clone(),
                workspace_roots: adoption_workspace_root.map(|root| vec![root]),
                model_id: requested_model.clone(),
                exclude_items: Some(true),
            };
            let encoded = serde_json::to_value(native_params).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse session/resume params could not be encoded",
                )
            });
            match encoded {
                Ok(value) => ("session/resume", value),
                Err(error) => {
                    return self.fail_session_start(
                        &params,
                        session,
                        StartPoint::NativeRefusalBeforeDispatch,
                        "encode",
                        error,
                    );
                }
            }
        } else {
            let native_params = NativeSessionStartParams {
                command_id: native_operation,
                session_id: fresh_native_ref.clone(),
                workspace_root: Some(workspace.to_string_lossy().into_owned()),
                approval_mode: requested_approval.clone(),
            };
            let encoded = serde_json::to_value(native_params).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse session/start params could not be encoded",
                )
            });
            match encoded {
                Ok(value) => ("session/start", value),
                Err(error) => {
                    return self.fail_session_start(
                        &params,
                        session,
                        StartPoint::NativeRefusalBeforeDispatch,
                        "encode",
                        error,
                    );
                }
            }
        };
        if let Some(task) = &task {
            task.source
                .journal
                .begin(
                    task.params.scope.op_id.clone(),
                    Some(task.params.scope.rev),
                    session_method,
                    &params_value,
                )
                .await?;
        }
        let response_value = match session
            .native_client
            .call(session_method, params_value, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Ok(response) => response,
            Err(error) => {
                let point = if error.code == ErrorCode::NativeRejected
                    || native_no_write(error.code.as_str())
                {
                    StartPoint::NativeRefusalBeforeDispatch
                } else {
                    StartPoint::TransportLost
                };
                let message = format!("Muse {session_method}: {}", error.message);
                return self.fail_session_start(
                    &params,
                    session,
                    point,
                    "session",
                    error.with_message(message),
                );
            }
        };
        let configured = async {
        // A lost resume reply leaves the write unknown under the minted
        // command id; the resume is never dispatched a second time.
        let mut resume_pointers = Vec::new();
        let (native_session, view_cursor) = if resume_subject.is_some() {
            let mut resumed = match serde_json::from_value::<NativeSessionResumeResult>(
                response_value.clone(),
            ) {
                Ok(resumed)
                    if !resumed.session.session_id.trim().is_empty()
                        && resume_subject.as_ref().is_some_and(|subject| {
                            subject.native_ref == resumed.session.session_id
                        })
                        // excludeItems=true was requested: the served history
                        // must be excluded (mode "none"), never republished.
                        && resumed.history.mode == "none" =>
                {
                    resumed
                }
                _ => {
                    // The retained session id stays: a mismatched host
                    // identity (or served history) fails the resume without
                    // adopting the foreign identity.
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        format!(
                            "Muse {session_method} returned without the exact retained session identity and excluded history"
                        ),
                    ));
                }
            };
            // Resume does not emit session/started. Bind only this verified
            // response identity before readiness, including early health pushes
            // queued behind requests belonging to the retained generation.
            session.session_id = Some(resumed.session.session_id.clone());
            session
                .events
                .view_readback(
                    resumed.session.session_id.clone(),
                    resumed.history.unavailable_reason(),
                )
                .await?;
            // Late-joiner pointers are pulled after readiness (below): the
            // full payloads arrive as re-issued server-to-client requests
            // right after this response, and the pull covers any re-issue the
            // stream loses. The re-issues buffer until a turn associates, so
            // adoption still registers before they apply.
            if !resumed.pending_requests.is_empty() {
                resume_pointers = std::mem::take(&mut resumed.pending_requests);
            }
            if resumed.session.status != "idle" {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Muse session/resume did not prove the resumed session idle; no input was sent",
                ));
            }
            if let Some(task) = task
                .as_ref()
                .filter(|_| workspace_proof)
            {
                let target = Path::new(&task.params.workspace).canonicalize().map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external Task workspace could not be canonicalized after resume",
                    )
                })?;
                verify_task_workspace_user_shell(
                    &session.native_client,
                    &resumed.session.session_id,
                    &target,
                )
                .await?;
            }
            (resumed.session, resumed.view_cursor)
        } else {
            let started = match serde_json::from_value::<NativeSessionStartResult>(
                response_value.clone(),
            ) {
                Ok(started) if !started.session.session_id.trim().is_empty() => started,
                _ => {
                    if let Some(session_id) = response_value
                        .get("session")
                        .and_then(|session| session.get("sessionId"))
                        .and_then(Value::as_str)
                        && !session_id.trim().is_empty()
                    {
                        session.session_id = Some(session_id.to_owned());
                    }
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        format!(
                            "Muse {session_method} returned without the exact expected session identity"
                        ),
                    ));
                }
            };
            if started.session.status != "idle" {
                session.session_id = Some(started.session.session_id.clone());
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Muse session/start did not prove the new session idle; no input was sent",
                ));
            }
            (started.session, started.view_cursor)
        };
        session.session_id = Some(native_session.session_id.clone());
        let effective_effort = Self::apply_start_effort(
                &session,
                &native_session,
                &view_cursor,
                initialized_native.effort.as_deref(),
            )
            .await?;
        // The exact setter acknowledgement proves durable admission. A view
        // page may omit the change, but a fresh conflicting report still fails.
        let effort_matches =
            effective_effort.is_none() || effective_effort == initialized_native.effort;
        let effort_verified = initialized_native.effort.is_some() && effort_matches;
        // Repair an already-selected contributor route retained by an older
        // generation. A refused resume override still fails the selector
        // check below without sending input.
        let resume_route = resume_route.filter(|route| {
            route.profile_id.is_some()
                && native_session.model_id.as_deref() == Some(route.model_id.as_str())
                && native_session.provider_id.as_deref() == Some(route.provider_id.as_str())
        });
        let model_set = Self::align_resume_model(&session, &native_session, resume_route)
            .await?;
        let approval_set = Self::align_resume_approval(
                &session,
                &native_session,
                resume_subject.is_some(),
                requested_approval.as_deref(),
            )
            .await?;
        let setters_ran = model_set || approval_set;
        // Effective readback: one `session/read` confirms both aligned values
        // (the `Session` object carries `modelId` and `approvalMode`); when
        // no setter ran, the start/resume result already states them.
        let (effective_model, effective_approval) =
            if setters_ran {
                let reread =
                    match read_owned_session(&session.native_client, &native_session.session_id)
                        .await
                    {
                        Ok(reread) => {
                            if let Some(reason) = reread.history.unavailable_reason() {
                                let loss = session
                                    .events
                                    .view_readback(reread.session.session_id.clone(), Some(reason))
                                    .await;
                                loss?;
                                return Err(Error::new(
                                    ErrorCode::Unknown,
                                    "Muse settings readback view is unavailable",
                                ));
                            }
                            reread.session
                        }
                        Err(error) => return Err(error),
                    };
                (
                    reread.model_id.clone(),
                    reread.approval_mode.map(|state| state.mode),
                )
            } else {
                (
                    native_session.model_id.clone(),
                    native_session
                        .approval_mode
                        .as_ref()
                        .map(|state| state.mode.clone()),
                )
            };
        // This proves selector admission. Only the response observer can
        // verify the serving model.
        session.expected_model = effective_model.clone();
        let model_selected = match requested_model.as_deref() {
            None => effective_model
                .as_deref()
                .is_some_and(|model| !model.trim().is_empty()),
            Some(requested) => effective_model.as_deref() == Some(requested),
        };
        let approval_verified = requested_approval
            .as_deref()
            .is_some_and(|approval| effective_approval.as_deref() == Some(approval));
        let workspace_text = workspace.to_string_lossy();
        let effective_root = if workspace_proof {
            // The native working-directory proof has already settled this resume.
            Some(workspace_text.as_ref())
        } else {
            native_session.workspace_root.as_deref()
        };
        let effective = start_effective_readback(StartEffectiveReadback {
            model: effective_model.clone(),
            model_verified: Some(false),
            effort: initialized_native.effort.clone(),
            effort_verified,
            cwd: Some(effective_root.map(str::to_owned)),
            permissions: Some(Value::Null),
            catalogue_omits_model: initialized_native.catalogue_omits_model,
            context_points: vec![InjectPoint::NextInput, InjectPoint::ActiveTurn],
            extra: vec![
                (
                    "model_provider".to_owned(),
                    json!(native_session.provider_id.clone()),
                ),
                ("approval".to_owned(), json!(effective_approval.clone())),
                (
                    "approval_verified".to_owned(),
                    Value::Bool(approval_verified),
                ),
                ("permissions_verified".to_owned(), Value::Bool(false)),
                (
                    "schema_fingerprint".to_owned(),
                    json!(initialized_native.fingerprint.clone()),
                ),
            ],
            ..Default::default()
        });
        // The effective settings are checked BEFORE readiness: on any
        // mismatch no `session.ready` is published.
        let checks = [
            (
                model_selected,
                "model",
                requested_model.as_deref(),
                effective_model.as_deref(),
            ),
            (
                effective_root.is_some_and(|root| paths_equal(Path::new(root), &workspace)),
                "workspace root",
                Some(workspace_text.as_ref()),
                effective_root,
            ),
            (
                effort_matches,
                "reasoning effort",
                initialized_native.effort.as_deref(),
                effective_effort.as_deref(),
            ),
            (
                requested_approval.is_none() || approval_verified,
                "approval mode",
                requested_approval.as_deref(),
                effective_approval.as_deref(),
            ),
        ];
        if let Some((_, field, requested, reported)) = checks.into_iter().find(|check| !check.0) {
            let describe = |value: Option<&str>| match value {
                Some(value) => format!("{:?}", policy.redact_bounded(value, 512)),
                None => "<absent>".to_owned(),
            };
            return Err(Error::new(
                    ErrorCode::ProfileError,
                    format!(
                        "Muse {field} did not match the frozen profile (expected {}, reported {})",
                        describe(requested),
                        describe(reported)
                    ),
                ));
        }
        Ok((native_session, effective, resume_pointers))
        }.await;
        let (native_session, effective, resume_pointers) = match configured {
            Ok(configured) => configured,
            Err(error) => {
                return self.fail_session_start(
                    &params,
                    session,
                    StartPoint::AfterDispatch,
                    "settings",
                    error,
                );
            }
        };
        if fresh_native_ref
            .as_ref()
            .is_some_and(|expected| expected != &native_session.session_id)
        {
            return self.fail_session_start(
                &params,
                session,
                StartPoint::AfterDispatch,
                "session",
                Error::new(
                    ErrorCode::ScopeMismatch,
                    "Muse Task session did not echo its requested identity",
                ),
            );
        }
        if let Err(error) =
            Self::publish_start_ready(&mut session, &native_session, &effective).await
        {
            return self.fail_session_start(
                &params,
                session,
                StartPoint::AfterDispatch,
                "ready",
                error,
            );
        }
        let mut snapshot_pull: Option<bool> = None;
        // Adoption is best-effort and never fails the resume: entries that
        // bind to a live turn open, the dead generation's orphans drop. It
        // runs after readiness so a corrupt snapshot entry gaps the source
        // without failing the resume itself.
        if !resume_pointers.is_empty() {
            snapshot_pull = Some(
                adopt_resume_snapshot(
                    &session.native_client,
                    &session.events,
                    native_session.session_id.as_str(),
                    &resume_pointers,
                )
                .await,
            );
        }
        let requested = start_requested_plan(StartRequestedPlan {
            model: requested_model,
            effort: initialized_native.effort,
            cwd: workspace.to_string_lossy().into_owned(),
            permissions: Some(requested_permissions),
            approval: Some(requested_approval),
            ..Default::default()
        });
        let mut result = start_ready_result(
            &params,
            &session.native_scope,
            &native_session.session_id,
            requested,
            effective,
        );
        // Whether the resume late-joiner pull landed. `failed` is visible but
        // never fatal: the re-issued stream requests still adopt the pointers.
        if let Some(pulled) = snapshot_pull
            && let Some(fields) = result.as_object_mut()
        {
            fields.insert(
                "snapshot_pull".to_owned(),
                Value::String(if pulled {
                    "ok".to_owned()
                } else {
                    "failed".to_owned()
                }),
            );
        }
        self.session = Some(session);
        Ok(result)
    }
}

/// Prove Muse actually relocated an adopted session before the Task's first
/// business input. The userShell request is a fixed read-only path query; its
/// durable completion must bind to this command and session exactly.
async fn verify_task_workspace_user_shell(
    client: &NativeClient,
    session_id: &str,
    workspace: &Path,
) -> Result<()> {
    const COMMAND: &str = "(Get-Location).ProviderPath";
    const OUTPUT_LIMIT: usize = 4096;
    let command_id = new_command_id();
    let acknowledgement = client
        .call(
            "session/userShell",
            json!({
                "commandId": command_id,
                "sessionId": session_id,
                "commandText": COMMAND,
            }),
            Instant::now() + RPC_TIMEOUT,
        )
        .await?;
    if acknowledgement.get("commandId").and_then(Value::as_str) != Some(command_id.as_str())
        || acknowledgement.get("status").and_then(Value::as_str) != Some("accepted")
    {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            "Muse did not acknowledge the exact external workspace proof command",
        ));
    }
    let deadline = Instant::now() + std::time::Duration::from_secs(10);
    use eliot_plugin::retry::{RetryOperation, poll_idempotent};
    use std::ops::ControlFlow;
    // Poll only the read. The userShell command above is never retried.
    poll_idempotent(RetryOperation::ReadinessPoll, deadline, async || {
        let result: Result<Option<()>> = async {
            let page: NativeViewPageResult = serde_json::from_value(
                client
                    .call(
                        "view/page",
                        serde_json::to_value(NativeViewPageParams {
                            session_id: session_id.to_owned(),
                            limit: 64,
                            direction: Some("backward".to_owned()),
                            cursor: None,
                        })
                        .map_err(|_| {
                            Error::new(
                                ErrorCode::Internal,
                                "Muse workspace proof page params could not be encoded",
                            )
                        })?,
                        deadline,
                    )
                    .await?,
            )
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse workspace proof page was invalid",
                )
            })?;
            for event in page
                .events
                .iter()
                .filter(|event| event.method == "item/completed")
            {
                let params = &event.params;
                if params.get("sessionId").and_then(Value::as_str) != Some(session_id)
                    || params.pointer("/item/commandId").and_then(Value::as_str)
                        != Some(command_id.as_str())
                {
                    continue;
                }
                let item = params.get("item").ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse workspace proof completion omitted its item",
                    )
                })?;
                let output = item
                    .get("visibleOutput")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse workspace proof completion omitted its output",
                        )
                    })?;
                if item.get("kind").and_then(Value::as_str) != Some("userShell")
                    || item.get("status").and_then(Value::as_str) != Some("completed")
                    || item.get("turnId") != Some(&Value::Null)
                    || item.get("commandText").and_then(Value::as_str) != Some(COMMAND)
                    || item.get("exitCode").and_then(Value::as_i64) != Some(0)
                    || output.len() > OUTPUT_LIMIT
                    || !paths_equal(Path::new(output.trim()), workspace)
                {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse did not prove the adopted session working directory",
                    ));
                }
                return Ok(Some(()));
            }
            Ok(None)
        }
        .await;
        match result {
            Ok(None) => ControlFlow::Continue(()),
            result => ControlFlow::Break(result.map(|_| ())),
        }
    })
    .await
    .unwrap_or_else(|| {
        Err(Error::new(
            ErrorCode::NativeReadback,
            "Muse workspace proof command did not complete before its deadline",
        ))
    })
}

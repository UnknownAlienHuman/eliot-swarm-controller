use eliot_core::ErrorCode;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use eliot_core::{Error, FailureOrigin, InjectPoint, Result, TaskAttemptStartParams};
use eliot_plugin::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    MAX_FRAME_BYTES, MAX_TEXT_BYTES, PeerClient,
    acp::{
        ClientInfo, InitializeParams as AcpInitialize, SessionLoadParams, SessionNewParams,
        SessionResumeParams,
    },
    event_actor::wait_for_status,
    native_transport::{NativeFrameReceiver, process_birth_boundary},
    session::{
        ModelSelection, interrupt_settlement_outcome, native_no_write, register_native_process,
        unknown_snapshot, with_claimed_context, with_context_points,
        with_model_catalogue_diagnostic,
    },
    skill,
};
use serde_json::{Value, json};
use tokio::{
    sync::{Mutex, oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

use crate::{
    events::{self, Shared},
    hooks::{self, HookOutput, HookServer},
    host::TIMEOUT,
    native::{
        AgyClient, AgyFrame, AgyProcess, ConfigOption, FencedKind, InitializeResult,
        LoadSessionResult, PreparedFencedCall, SessionResult, SetConfigOptionResult, StreamState,
        prompt_params,
    },
    profile::Plan,
};

/// Best-effort deadline for the graceful `session/close` on terminate.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Bound for one send's native write plus first-association wait. The daemon
/// settles `plugin_rpc_timeout` at 30 s, so the plugin must settle first
/// with its own cause instead of racing to a joint timeout that reports
/// an empty diagnostic snapshot.
const SEND_TIMEOUT: Duration = Duration::from_secs(25);
/// Leave room for the daemon to settle the response within its 10 s bound.
const INTERRUPT_TIMEOUT: Duration = Duration::from_secs(8);

pub(crate) async fn await_newer_hook_tick(opened_at: u64, until: Instant) -> Result<()> {
    while process_birth_boundary()? <= opened_at {
        let now = Instant::now();
        if now >= until {
            return Err(Error::new(
                ErrorCode::Timeout,
                "Antigravity could not establish a new hook birth tick",
            ));
        }
        eliot_plugin::retry::wait_until(Some((now + Duration::from_millis(2)).min(until))).await;
    }
    Ok(())
}

fn admit_cancel(state: &events::State, turn_id: &str, owner_control: bool) -> Result<()> {
    if !owner_control && (state.source_unknown || state.batch_unknown) {
        return Err(Error::new(
            ErrorCode::Unknown,
            "Antigravity cannot confirm the cancel target while source or batch evidence is unresolved",
        ));
    }
    if state
        .active_turn()
        .map_or(!owner_control, |active| active != turn_id)
    {
        return Err(Error::new(
            ErrorCode::NativeNotDispatched,
            crate::capabilities::CANCEL_TURN_REFUSAL,
        ));
    }
    Ok(())
}

async fn wait_for_association(
    association: oneshot::Receiver<Result<()>>,
    deadline: Instant,
    turn: &str,
) -> Result<Value> {
    match timeout_at(deadline, association).await {
        Ok(Ok(Ok(()))) => Ok(json!({"state": "applied", "turn_id": turn})),
        Ok(Ok(Err(error))) if error.code == ErrorCode::NativeRejected => Ok(json!({
            "state": "rejected",
            "code": error.code,
            "message": "Antigravity rejected the prompt before admission",
            "where": error.failure_where,
            "origin": "harness",
        })),
        _ => Err(Error::new(
            ErrorCode::Unknown,
            "Antigravity input association is unconfirmed; input will not be resent",
        )),
    }
}

fn send_preparation_error(error: Error) -> Error {
    error
        .with_code(ErrorCode::NativeNotDispatched)
        .with_where("plugin.antigravity.send.prepare")
}

/// Configured Swarm owner rules are distinct from Antigravity's native
/// workspace and user instruction files. Send only the frozen configured
/// text, and only through the exact extension value advertised by initialize.
fn owner_rules_session_meta(
    init: &InitializeResult,
    owner_rules: Option<&str>,
) -> Result<Option<Value>> {
    let Some(owner_rules) = owner_rules else {
        return Ok(None);
    };
    if init
        .agent_capabilities
        .pointer("/_meta/antigravity/systemPrompt/append")
        != Some(&Value::Bool(true))
    {
        return Err(Error::new(
            ErrorCode::OwnerRulesUnavailable,
            "Antigravity did not advertise its system prompt append extension",
        ));
    }
    Ok(Some(json!({
        "antigravity": {
            "systemPrompt": {"append": owner_rules}
        }
    })))
}

pub(crate) struct OwnedHookConfig {
    path: PathBuf,
    root: PathBuf,
    remove_agents_dir: bool,
    remove_root: bool,
    /// Created skill files, removed first on cleanup.
    skill_files: Vec<PathBuf>,
    /// Created skill directories, innermost first.
    skill_dirs: Vec<PathBuf>,
}

impl OwnedHookConfig {
    pub fn root(&self) -> &Path {
        &self.root
    }
}

pub(crate) struct HookConfigGuard(pub(crate) Option<OwnedHookConfig>);

impl HookConfigGuard {
    pub(crate) fn root(&self) -> &Path {
        self.0
            .as_ref()
            .expect("armed Antigravity hook config guard")
            .root()
    }
}

impl Drop for HookConfigGuard {
    fn drop(&mut self) {
        if let Some(config) = &self.0 {
            remove_hook_config(config);
        }
    }
}

pub(crate) struct DeferredSteer {
    pub generation: i64,
    pub command_id: String,
    pub turn_id: String,
    pub receiver: oneshot::Receiver<Result<Value>>,
}

pub(crate) enum SteerStart {
    Deferred(DeferredSteer),
}

/// Advertised values for one config option id from a session open
/// (`session/new` or `session/load`) result. Surprises decode as no
/// values, so a required write rejects instead of guessing.
fn advertised_option_values(options: Option<&[ConfigOption]>, id: &str) -> Vec<String> {
    options
        .and_then(|options| options.iter().find(|option| option.id == id))
        .map(|option| {
            option
                .option_values()
                .into_iter()
                .map(|(value, _)| value)
                .collect()
        })
        .unwrap_or_default()
}

fn current_option_value(options: &[ConfigOption], id: &str) -> Option<String> {
    options
        .iter()
        .find(|option| option.id == id)
        .and_then(|option| option.current_value_str())
        .map(str::to_owned)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Readiness {
    Unavailable,
    Ready,
    /// The original start was acknowledged, but a later Configure is unresolved.
    ConfigureUnknown,
}

pub(crate) struct Session {
    pub agent: String,
    pub generation: i64,
    start_command: String,
    scope: String,
    conversation: String,
    native: AgyProcess,
    client: AgyClient,
    state: Shared,
    frames: Option<NativeFrameReceiver<AgyFrame>>,
    stream: watch::Receiver<StreamState>,
    task: Option<JoinHandle<()>>,
    hooks: Option<HookServer>,
    hook_config: Option<OwnedHookConfig>,
    mcp_config: Option<crate::mcp::OwnedConfig>,
    readiness: Readiness,
    steer_inflight: Option<i64>,
    stop: Option<(String, Result<Value>)>,
    /// Advertised `model` option values from the latest session open
    /// (`session/new` or `session/load` result), refreshed on resume.
    /// Required writes must name one of these; anything else rejects
    /// before any native write.
    advertised_models: Vec<String>,
    /// Advertised `thought_level` option values, refreshed like the models.
    advertised_levels: Vec<String>,
    /// Tracked native selectors: the base model id and thought level this
    /// session runs. Initialized from the effective start target (frozen
    /// profile or inherited overlay) and advanced only by verified
    /// configures, so an effort-only configure keeps the current base.
    current_base: String,
    current_level: Option<String>,
}

impl Session {
    fn refresh_advertised_options(&mut self, options: &[ConfigOption]) {
        self.advertised_models = advertised_option_values(Some(options), "model");
        self.advertised_levels = advertised_option_values(Some(options), "thought_level");
    }

    fn ready_for_dispatch(&self) -> bool {
        self.readiness == Readiness::Ready
    }

    fn open_start_identity(&self, start: &str) -> Option<(&str, &str)> {
        (self.start_command == start
            && self.stop.is_none()
            && *self.stream.borrow() == StreamState::Open)
            .then_some((self.scope.as_str(), self.conversation.as_str()))
    }

    pub(crate) fn runtime_start_identity(&self, start: &str) -> Option<(&str, &str)> {
        if !self.ready_for_dispatch() {
            return None;
        }
        self.open_start_identity(start)
    }

    pub(crate) fn runtime_agent_start_identity(&self, start: &str) -> Option<(&str, &str)> {
        if !matches!(
            self.readiness,
            Readiness::Ready | Readiness::ConfigureUnknown
        ) || self.native.transport.process_exit_observed()
            || self.scope.is_empty()
            || self.conversation.is_empty()
        {
            return None;
        }
        self.open_start_identity(start)
    }

    pub async fn spawn(
        params: &AgentStartParams,
        plan: &Plan,
        peer: &PeerClient,
        credential: &str,
        mut hook_config: HookConfigGuard,
        hooks: HookServer,
        mcp_config: Option<crate::mcp::OwnedConfig>,
    ) -> Result<Self> {
        let reserved = [
            hooks::ENV_HOOK_HELPER,
            hooks::ENV_HOOK_ENDPOINT,
            hooks::ENV_HOOK_TOKEN,
        ];
        if plan.launch.environment.iter().any(|(name, _)| {
            reserved
                .iter()
                .any(|reserved| name == std::ffi::OsStr::new(reserved))
        }) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity hook environment names are reserved for this generation",
            ));
        }
        if hook_config.root() != plan.hook_discovery {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity hook discovery root changed after staging",
            ));
        }
        let helper = hook_helper_path()?;
        let mut environment = plan.launch.environment.clone();
        environment.extend(hooks.endpoint_env());
        environment.push((hooks::ENV_HOOK_HELPER.into(), helper.into_os_string()));
        let launch = eliot_plugin::native_stdio::NativeLaunch {
            program: plan.launch.program.clone(),
            args: plan.launch.args.clone(),
            cwd: plan.launch.cwd.clone(),
            environment,
        };
        let mut native = AgyProcess::spawn(launch, plan.policy.clone()).await?;
        let client = native.client();
        let frames = native.take_frames()?;
        let stream = native.stream_state();
        let mut state = events::State::new(
            peer.clone(),
            credential.into(),
            params.agent_id.clone(),
            params.generation,
            plan.policy.clone(),
            String::new(),
            plan.launch.cwd.to_string_lossy().into_owned(),
        );
        state.bind_runtime_quota(&plan.launch);
        let state = Arc::new(Mutex::new(state));
        // Tracked selectors start at the effective start target (frozen
        // profile or inherited overlay); the advertised sets fill in once
        // the session opens and refresh on every resume.
        let (effective_base, effective_level) = plan.effective_target();
        Ok(Self {
            agent: params.agent_id.clone(),
            generation: params.generation,
            start_command: params.command_id.clone(),
            scope: plan.scope.clone(),
            conversation: String::new(),
            native,
            client,
            state,
            frames: Some(frames),
            stream,
            task: None,
            hooks: Some(hooks),
            hook_config: hook_config.0.take(),
            mcp_config,
            readiness: Readiness::Unavailable,
            steer_inflight: None,
            stop: None,
            advertised_models: Vec::new(),
            advertised_levels: Vec::new(),
            current_base: effective_base,
            current_level: effective_level,
        })
    }

    pub async fn start(
        &mut self,
        plan: &Plan,
        peer: &PeerClient,
        credential: &str,
        owner_rules: Option<&str>,
    ) -> Result<Value> {
        let task = self.state.lock().await.is_task();
        if !task {
            register_native_process(
                peer,
                credential,
                &self.agent,
                self.generation,
                self.native.pid(),
                "Antigravity",
                "ACP",
                "conversation",
                TIMEOUT,
            )
            .await?;
        }
        // The continuous ordered event processor must own the frame
        // channel before any fenced dispatch: the load reply (and its
        // preceding history) is consumed here, in wire order. For a
        // fresh session the conversation id binds after creation; for
        // resume it binds before load dispatch below.
        let frames = self
            .frames
            .take()
            .ok_or_else(|| Error::new(ErrorCode::Internal, "Antigravity reader disappeared"))?;
        let hooks = self.hooks.take().ok_or_else(|| {
            Error::new(ErrorCode::Internal, "Antigravity hook listener disappeared")
        })?;
        self.task = Some(events::spawn(
            frames,
            self.stream.clone(),
            self.state.clone(),
            self.client.clone(),
            hooks,
        ));
        let deadline = Instant::now() + TIMEOUT;
        let init_value = self
            .client
            .call(
                "initialize",
                json!(AcpInitialize {
                    protocol_version: 1,
                    client_capabilities: json!({
                        "fs": {"readTextFile": false, "writeTextFile": false},
                        "terminal": false,
                        "auth": {"terminal": false},
                    }),
                    client_info: ClientInfo {
                        name: "eliot-antigravity",
                        version: env!("CARGO_PKG_VERSION")
                    },
                }),
                deadline,
            )
            .await?;
        let init: InitializeResult = serde_json::from_value(init_value).map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Antigravity ACP initialize response did not match its envelope",
            )
        })?;
        if init.protocol_version != 1 {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity did not negotiate ACP v1",
            ));
        }
        let owner_rules_meta = owner_rules_session_meta(&init, owner_rules)?;
        if (task || plan.resume().is_some()) && !init.supports_load() && !init.supports_resume() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity ACP agent does not advertise session load or resume",
            ));
        }
        let session = if let Some(resume) = plan.resume() {
            // The load reply is fenced in wire order behind the history
            // replay it precedes: the event task discards validated
            // matching-session history until that reply is consumed, and
            // only then publishes the outcome here. Never gate on the
            // bare RPC return, which can overtake queued history.
            let mcp_server = plan.mcp_server_entry()?;
            let resume_method = if init.supports_resume() {
                "session/resume"
            } else {
                "session/load"
            };
            let resume_params = if init.supports_resume() {
                json!(SessionResumeParams {
                    cwd: json!(plan.launch.cwd),
                    mcp_servers: vec![mcp_server],
                    session_id: resume.to_owned(),
                    meta: owner_rules_meta.clone(),
                })
            } else {
                json!(SessionLoadParams {
                    cwd: json!(plan.launch.cwd),
                    mcp_servers: vec![mcp_server],
                    session_id: resume.to_owned(),
                    meta: owner_rules_meta.clone(),
                })
            };
            let prepared: PreparedFencedCall =
                self.client
                    .prepare_fenced(resume_method, resume_params, FencedKind::Load)?;
            let request_id = prepared.request_id().to_owned();
            let mut load_rx = {
                let mut state = self.state.lock().await;
                state.arm_load(request_id.clone(), resume).await?
            };
            let dispatched = self.client.dispatch_fenced(prepared, deadline).await;
            let registration = match dispatched {
                Ok((dispatched_id, registration)) if dispatched_id == request_id => registration,
                Ok((_, registration)) => {
                    drop(registration);
                    self.state.lock().await.abort_load(&request_id);
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Antigravity load registration changed request identity",
                    ));
                }
                Err(error) => {
                    self.state.lock().await.abort_load(&request_id);
                    return Err(error);
                }
            };
            self.state
                .lock()
                .await
                .attach_load_guard(&request_id, registration);
            let load_wait = timeout_at(deadline, load_rx.changed())
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Antigravity ACP load reply deadline elapsed",
                    )
                })
                .and_then(|changed| {
                    changed.map_err(|_| {
                        Error::new(
                            ErrorCode::Unknown,
                            "Antigravity ACP load outcome is unknown",
                        )
                    })
                });
            if let Err(error) = load_wait {
                self.state.lock().await.abort_load(&request_id);
                return Err(error);
            }
            let (outcome_id, loaded) = load_rx.borrow().clone().ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "Antigravity ACP load outcome is unknown",
                )
            })?;
            if outcome_id != request_id {
                self.state.lock().await.abort_load(&request_id);
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity load outcome changed request identity",
                ));
            }
            let loaded = loaded?;
            // Both load and resume bind the requested id by this correlated
            // call. If an Agent echoes one, it must be the exact retained id.
            let loaded: LoadSessionResult = serde_json::from_value(loaded).map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Antigravity ACP session restore response did not match its envelope",
                )
            })?;
            if loaded
                .session_id
                .as_deref()
                .is_some_and(|session_id| session_id != resume)
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity ACP session restore returned a different conversation",
                ));
            }
            SessionResult {
                session_id: resume.to_owned(),
                modes: loaded.modes,
                config_options: loaded.config_options,
            }
        } else {
            // The Agent-scoped swarm MCP server rides the documented ACP
            // session-setup surface, per run and per Agent: no owner-global
            // config is touched, and the Agent authenticates with its own
            // inherited identity, never the owner token.
            let created = self
                .client
                .call(
                    "session/new",
                    json!(SessionNewParams {
                        cwd: json!(plan.launch.cwd),
                        mcp_servers: vec![plan.mcp_server_entry()?],
                        meta: owner_rules_meta,
                    }),
                    deadline,
                )
                .await?;
            serde_json::from_value(created).map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Antigravity ACP session response did not match its envelope",
                )
            })?
        };
        let mut effective = plan.check_session(&init, &session)?;
        self.current_base = effective
            .get("model")
            .and_then(Value::as_str)
            .filter(|model| !model.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "Antigravity effective model was not read back",
                )
            })?
            .to_owned();
        self.current_level = effective
            .get("thought_level")
            .and_then(Value::as_str)
            .map(str::to_owned);
        // Keep the advertised values as metadata for the observed selectors.
        self.refresh_advertised_options(session.config_options.as_deref().unwrap_or_default());
        let config_writes = plan.config_writes();
        let catalogue_omits_model = !config_writes.is_empty()
            && !self
                .advertised_models
                .iter()
                .any(|id| id == &self.current_base);
        self.conversation = session.session_id.clone();
        {
            let mut state = self.state.lock().await;
            state.bind_conversation(&self.conversation).await?;
        }
        // The native model selector changes the advertised thought levels.
        // Validate each level against the config options echoed after that
        // model write, never against only the session-open snapshot.
        for (config_id, value) in config_writes {
            if config_id == "thought_level" {
                let model_is_advertised = self
                    .advertised_models
                    .iter()
                    .any(|id| id == &self.current_base);
                if (model_is_advertised || value == "max")
                    && !self.advertised_levels.iter().any(|id| id == &value)
                {
                    return Err(Error::new(
                        ErrorCode::ProfileError,
                        "Antigravity thought level is not advertised by the selected ACP model",
                    ));
                }
            }
            let options = self
                .write_config_option(&config_id, &value, deadline)
                .await?;
            self.refresh_advertised_options(&options);
            if config_id == "model" {
                self.current_base = current_option_value(&options, "model").ok_or_else(|| {
                    Error::new(ErrorCode::Unknown, "Antigravity model was not read back")
                })?;
            } else if config_id == "thought_level" {
                self.current_level = current_option_value(&options, "thought_level");
            }
            if let Some(current) = current_option_value(&options, "model") {
                effective["model"] = json!(current);
            }
            if let Some(current) = current_option_value(&options, "thought_level") {
                effective["thought_level"] = json!(current);
            }
        }
        // A requested session mode must be one the server actually
        // advertised for this session. Use the echoed config option as the
        // native readback; `session/set_mode` returns only an empty ack.
        if let Some(mode) = plan.mode() {
            let advertised = session
                .modes
                .as_ref()
                .is_some_and(|modes| modes.available_modes.iter().any(|m| m.id == mode));
            let advertised_config = session
                .config_options
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|option| {
                    option.id == "mode"
                        && option.category.as_deref() == Some("mode")
                        && option.kind == "select"
                        && option.option_values().iter().any(|(id, _)| id == mode)
                });
            if !advertised || !advertised_config {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "Antigravity requested session mode is not advertised by the ACP session",
                ));
            }
            let options = self.write_config_option("mode", mode, deadline).await?;
            let current_mode = current_option_value(&options, "mode");
            if current_mode.as_deref() != Some(mode) {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Antigravity session mode was not read back",
                ));
            }
            if let Some(object) = effective.as_object_mut() {
                object.insert("mode".to_owned(), json!(current_mode));
                object.insert("mode_verified".to_owned(), Value::Bool(true));
            }
        }
        effective["model_verified"] = Value::Bool(true);
        let effective = with_model_catalogue_diagnostic(effective, catalogue_omits_model);
        let effective = with_context_points(
            effective,
            &[InjectPoint::NextInput, InjectPoint::TurnSafePoint],
        );
        if *self.stream.borrow() != StreamState::Open {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Antigravity ACP stream is already incomplete",
            ));
        }
        {
            let mut state = self.state.lock().await;
            state.observe_quota_model(&self.current_base);
            state.ready(&self.scope, effective.clone()).await?;
        }
        self.readiness = Readiness::Ready;
        Ok(
            json!({"agent_id": self.agent, "generation": self.generation,
            "command_id": self.start_command, "state": "ready", "native_scope": self.scope,
            "native_ref": self.conversation, "requested": plan.requested(), "effective": effective}),
        )
    }

    pub(crate) async fn spawn_task(
        params: &TaskAttemptStartParams,
        agent_params: &AgentStartParams,
        plan: &Plan,
        peer: &PeerClient,
        hook: (HookConfigGuard, HookServer),
        mcp_config: Option<crate::mcp::OwnedConfig>,
        source: crate::task::TaskSource,
    ) -> Result<Self> {
        let (config, hooks) = hook;
        let session = Self::spawn(
            agent_params,
            plan,
            peer,
            &params.task_credential,
            config,
            hooks,
            mcp_config,
        )
        .await?;
        session.state.lock().await.bind_task_source(source);
        Ok(session)
    }

    pub(crate) async fn bind_agent_journal(
        &mut self,
        journal: eliot_plugin::peer::journal::Journal,
        daemon: watch::Receiver<Option<PeerClient>>,
    ) {
        self.state.lock().await.bind_agent_journal(journal, daemon);
    }

    pub(crate) async fn task_send(&mut self, op_id: &str, text: &str) -> Result<Value> {
        if self.state.lock().await.contains_secret(text) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Antigravity Task input contains a Runtime credential",
            ));
        }
        self.send_text(op_id, text, &[]).await
    }

    pub(crate) async fn task_read_turn(&self, op_id: &str) -> Option<String> {
        let state = self.state.lock().await;
        state.task_turn_for_command(op_id).map(str::to_owned)
    }

    pub(crate) async fn task_is_idle(&self) -> bool {
        let state = self.state.lock().await;
        self.ready_for_dispatch()
            && state.active_turn().is_none()
            && !state.source_unknown
            && !state.batch_unknown
            && !self.native.transport.process_exit_observed()
    }

    pub(crate) async fn task_interrupt(&mut self, op_id: &str, turn_id: &str) -> Result<Value> {
        self.interrupt_turn(op_id, Some(turn_id), false).await
    }

    pub(crate) async fn task_stop(&mut self, op_id: &str) -> Result<Value> {
        let active = self.state.lock().await.active_turn().map(str::to_owned);
        if let Some(turn) = active {
            let outcome = self.task_interrupt(op_id, &turn).await;
            if !self.task_is_idle().await {
                return Err(outcome.err().unwrap_or_else(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Antigravity Task turn has no terminal receipt",
                    )
                }));
            }
        }
        self.stop_operation(op_id.to_owned()).await
    }

    pub async fn command(&mut self, params: AgentCommandParams) -> Result<Value> {
        match &params.verb {
            AgentCommandVerb::Send => self.send(params).await,
            AgentCommandVerb::Configure => self.configure(params).await,
            AgentCommandVerb::Steer => Err(Error::new(
                ErrorCode::Internal,
                "Antigravity steer must use the deferred host response path",
            )),
            AgentCommandVerb::Interrupt => self.interrupt(params).await,
            AgentCommandVerb::Approve | AgentCommandVerb::Deny => self.reply_request(params).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity supports send, configure, steer, interrupt, approve and deny; inject and answer are unsupported",
            )),
        }
    }

    /// Answer one open native permission ask with the explicit
    /// owner/manager decision. Replays the retained outcome for the exact
    /// command id; a reused command id bound to a different reply is a
    /// source-integrity error, never a second native write.
    async fn reply_request(&mut self, params: AgentCommandParams) -> Result<Value> {
        let turn_id = params
            .turn_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Antigravity request reply needs its captured turn id",
                )
            })?;
        let request_id = params
            .request_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Antigravity request reply needs its captured request id",
                )
            })?;
        // The event task owns no transport client: the native decision
        // travels on this call, serialized behind queued frames. A dead
        // native process latches unknown without attempting a write.
        if self.native.transport.process_exit_observed() {
            let mut state = self.state.lock().await;
            state.retain_unknown_reply(request_id, &params.command_id);
            return Ok(eliot_plugin::session::unknown_control(
                "Antigravity request reply destination is unavailable; it will not be repeated",
            ));
        }
        let native = self.client.clone();
        let result = match self
            .state
            .lock()
            .await
            .reply_request(
                &params.command_id,
                request_id,
                turn_id,
                params.verb.as_str(),
                &params.args,
                &native,
            )
            .await
        {
            Ok(result) => result,
            Err(_) => eliot_plugin::session::unknown_control(
                "Antigravity request reply outcome is unknown",
            ),
        };
        Ok(result)
    }

    /// One verified `session/set_config_option` write: the echoed option
    /// set must carry the written value back. A missing or mismatched echo
    /// is unknown: the write may have applied.
    async fn write_config_option(
        &self,
        config_id: &str,
        value: &str,
        deadline: Instant,
    ) -> Result<Vec<ConfigOption>> {
        let echoed = self
            .client
            .call(
                "session/set_config_option",
                json!({"sessionId": self.conversation, "configId": config_id, "value": value}),
                deadline,
            )
            .await?;
        let echoed: SetConfigOptionResult = serde_json::from_value(echoed).map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Antigravity ACP set_config_option response did not match its envelope",
            )
        })?;
        let verified = echoed
            .config_options
            .iter()
            .find(|option| option.id == config_id)
            .and_then(|option| option.current_value_str())
            .is_some_and(|current| current == value);
        if !verified {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Antigravity ACP config write was not echoed by the server",
            ));
        }
        Ok(echoed.config_options)
    }

    /// Restore and read back the original model/effort cohort after a
    /// configure write fails. The session is frozen by the caller if this
    /// cannot prove both original selectors.
    async fn restore_config_cohort(&mut self, model: &str, effort: Option<&str>) -> bool {
        let deadline = Instant::now() + TIMEOUT;
        let Ok(mut options) = self.write_config_option("model", model, deadline).await else {
            return false;
        };
        self.refresh_advertised_options(&options);
        if let Some(effort) = effort
            && current_option_value(&options, "thought_level").as_deref() != Some(effort)
        {
            let selection =
                ModelSelection::new(model, self.advertised_models.iter().find(|id| *id == model));
            if !selection.allows_effort(|_| self.advertised_levels.iter().any(|id| id == effort)) {
                return false;
            }
            let Ok(echoed) = self
                .write_config_option("thought_level", effort, deadline)
                .await
            else {
                return false;
            };
            options = echoed;
            self.refresh_advertised_options(&options);
        }
        let restored = current_option_value(&options, "model").as_deref() == Some(model)
            && current_option_value(&options, "thought_level").as_deref() == effort;
        if restored {
            self.current_base = model.to_owned();
            self.current_level = effort.map(str::to_owned);
        }
        restored
    }

    /// Native `configure`: switch the live session's `model` and
    /// `thought_level` selectors through `session/set_config_option` and
    /// prove each write with its echoed current value. A missing model
    /// option is advisory. Anything ambiguous after a write is unknown, and nothing
    /// is stored by this layer (the Router stores the overlay only after
    /// this proof). Always writes the resolved selectors, so a retried
    /// configure after an uncertain outcome is idempotent.
    pub async fn configure(&mut self, params: AgentCommandParams) -> Result<Value> {
        if params.turn_id.is_some() || params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity configure targets the session, without a turn or request target",
            ));
        }
        if self.native.transport.process_exit_observed() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Antigravity process exited; the configuration was not dispatched",
            ));
        }
        if !self.ready_for_dispatch() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Antigravity session readiness is unresolved",
            ));
        }
        // Pre-write validation failures reject with proof of no effect
        // (the resolver is pure and nothing has been written yet), so the
        // settings lane stays free. Only an ambiguous outcome at or after
        // the first write is unknown.
        let target = match crate::profile::resolve_configure_target(
            &params.args,
            &self.current_base,
            self.current_level.as_deref(),
        ) {
            Ok(target) => target,
            Err(error) if matches!(error.code.as_str(), "invalid" | "unsupported") => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": error.message,
                }));
            }
            Err(error) => return Err(error),
        };
        let old_base = self.current_base.clone();
        let old_level = self.current_level.clone();
        let catalogue_omits_model = !self.advertised_models.iter().any(|id| id == &target.base);
        let target_model_advertised = !catalogue_omits_model;
        if target.base == old_base
            && target.level.as_deref().is_some_and(|level| {
                (target_model_advertised || level == "max")
                    && !self.advertised_levels.iter().any(|id| id == level)
            })
        {
            return Ok(json!({
                "state": "rejected",
                "reason": "Antigravity thought level is not advertised by the ACP session",
            }));
        }
        let deadline = Instant::now() + TIMEOUT;
        let model_options = match self
            .write_config_option("model", &target.base, deadline)
            .await
        {
            Ok(options) => options,
            Err(error) if error.code == ErrorCode::NativeRejected => {
                return Ok(with_model_catalogue_diagnostic(
                    json!({
                        "state": "rejected",
                        "reason": error.message,
                        "origin": FailureOrigin::Harness,
                        "origin_evidence": "ACP model setter returned a native error",
                        "where": "plugin.antigravity.configure.set_model",
                    }),
                    catalogue_omits_model,
                ));
            }
            Err(_)
                if self
                    .restore_config_cohort(&old_base, old_level.as_deref())
                    .await =>
            {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Antigravity model write was not verified; the prior model and effort were restored",
                    "model_verified": false,
                    "effort_verified": false,
                }));
            }
            Err(_) => {
                self.readiness = Readiness::ConfigureUnknown;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Antigravity configure could not verify restoration after its model write",
                ));
            }
        };
        self.refresh_advertised_options(&model_options);
        if current_option_value(&model_options, "model").as_deref() != Some(target.base.as_str()) {
            if self
                .restore_config_cohort(&old_base, old_level.as_deref())
                .await
            {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Antigravity model write did not match its requested selector; the prior model and effort were restored",
                    "model_verified": false,
                    "effort_verified": false,
                }));
            }
            self.readiness = Readiness::ConfigureUnknown;
            return Err(Error::new(
                ErrorCode::Unknown,
                "Antigravity configure could not verify restoration after its model readback",
            ));
        }
        if target.level.as_deref().is_some_and(|level| {
            (level == "max" || self.advertised_models.iter().any(|id| id == &target.base))
                && !self.advertised_levels.iter().any(|id| id == level)
        }) {
            if self
                .restore_config_cohort(&old_base, old_level.as_deref())
                .await
            {
                return Ok(with_model_catalogue_diagnostic(
                    json!({
                        "state": "rejected",
                        "reason": "Antigravity thought level is not advertised for the selected ACP model; the prior model and effort were restored",
                        "model_verified": false,
                        "effort_verified": false,
                    }),
                    catalogue_omits_model,
                ));
            }
            self.readiness = Readiness::ConfigureUnknown;
            return Err(Error::new(
                ErrorCode::Unknown,
                "Antigravity configure could not verify restoration after thought-level preflight",
            ));
        }
        if let Some(level) = target.level.as_deref() {
            let options = match self
                .write_config_option("thought_level", level, deadline)
                .await
            {
                Ok(options) => options,
                Err(error)
                    if self
                        .restore_config_cohort(&old_base, old_level.as_deref())
                        .await =>
                {
                    return Ok(with_model_catalogue_diagnostic(
                        json!({
                            "state": "rejected",
                            "reason": error.message,
                            "origin": (error.code == ErrorCode::NativeRejected)
                                .then_some(FailureOrigin::Harness),
                            "origin_evidence": (error.code == ErrorCode::NativeRejected)
                                .then_some("ACP thought level setter returned a native error"),
                            "where": (error.code == ErrorCode::NativeRejected)
                                .then_some("plugin.antigravity.configure.set_thought_level"),
                            "model_verified": false,
                            "effort_verified": false,
                        }),
                        catalogue_omits_model,
                    ));
                }
                Err(_) => {
                    self.readiness = Readiness::ConfigureUnknown;
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Antigravity configure could not verify restoration after its thought-level write",
                    ));
                }
            };
            self.refresh_advertised_options(&options);
            if current_option_value(&options, "model").as_deref() != Some(target.base.as_str())
                || current_option_value(&options, "thought_level").as_deref() != Some(level)
            {
                if self
                    .restore_config_cohort(&old_base, old_level.as_deref())
                    .await
                {
                    return Ok(with_model_catalogue_diagnostic(
                        json!({
                            "state": "rejected",
                            "reason": "Antigravity did not read back the requested model and effort together; the prior model and effort were restored",
                            "model_verified": false,
                            "effort_verified": false,
                        }),
                        catalogue_omits_model,
                    ));
                }
                self.readiness = Readiness::ConfigureUnknown;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Antigravity configure could not verify restoration after cohort readback",
                ));
            }
        }
        self.current_base = target.base;
        self.current_level = if target.level.is_some() {
            target.level.clone()
        } else {
            current_option_value(&model_options, "thought_level")
        };
        self.state
            .lock()
            .await
            .observe_quota_model(&self.current_base);
        let effective_model = if target.level.is_some() {
            target.effective_model
        } else {
            self.current_level.as_deref().map_or_else(
                || self.current_base.clone(),
                |level| format!("{}-{level}", self.current_base),
            )
        };
        Ok(with_model_catalogue_diagnostic(
            json!({
                "state": "applied",
                "model": effective_model,
                "effort": self.current_level.clone(),
                "model_verified": true,
                "effort_verified": self.current_level.is_some(),
            }),
            catalogue_omits_model,
        ))
    }

    pub async fn send(&mut self, params: AgentCommandParams) -> Result<Value> {
        if params.turn_id.is_some()
            || params.request_id.is_some()
            || params.args.as_object().is_none_or(|args| args.len() != 1)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity send accepts only args.text, without a turn or request target",
            ));
        }
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Antigravity send requires args.text"))?;
        self.send_text(&params.command_id, text, &params.context)
            .await
    }

    async fn send_text(
        &mut self,
        op_id: &str,
        text: &str,
        context: &[eliot_core::ContextItem],
    ) -> Result<Value> {
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Antigravity input exceeds the text bound",
            ));
        }
        if op_id == self.start_command && !self.state.lock().await.is_task()
            || self.stop.as_ref().is_some_and(|s| s.0 == op_id)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity command id belongs to another operation",
            ));
        }
        if self.native.transport.process_exit_observed() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Antigravity process exited; new input was not dispatched",
            )
            .with_where("plugin.antigravity.send.prepare"));
        }
        if !self.ready_for_dispatch() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Antigravity session readiness is unresolved",
            )
            .with_where("plugin.antigravity.send.prepare"));
        }
        let manual_compaction_requested = text.split_whitespace().next() == Some("/compact");
        let combined =
            with_claimed_context(text, context, "Antigravity").map_err(send_preparation_error)?;
        let turn = format!("agy-{}", ulid::Ulid::generate());
        let deadline = Instant::now() + SEND_TIMEOUT;
        let prepared = self
            .client
            .prepare_fenced(
                "session/prompt",
                prompt_params(&self.conversation, &combined),
                FencedKind::Prompt,
            )
            .map_err(send_preparation_error)?;
        let (write, registration) = prepared.split();
        let association = {
            let mut state = timeout_at(deadline, self.state.lock()).await.map_err(|_| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Antigravity input preparation timed out",
                )
                .with_where("plugin.antigravity.send.prepare")
            })?;
            let opened_at = process_birth_boundary().map_err(send_preparation_error)?;
            // A newly launched native helper must be strictly newer even when
            // the OS exposes process births in coarse clock ticks.
            await_newer_hook_tick(
                opened_at,
                (Instant::now() + Duration::from_millis(100)).min(deadline),
            )
            .await
            .map_err(send_preparation_error)?;
            let association = state
                .prepare(
                    op_id.to_owned(),
                    turn.clone(),
                    manual_compaction_requested,
                    opened_at,
                )
                .map_err(send_preparation_error)?;
            state.attach_context(op_id, context.to_vec())?;
            // Transfer the fence before I/O. A slow event commit must not
            // hold the send RPC open or drop a still-live native call.
            state.arm_fenced(registration, &turn);
            association
        };
        let unknown = Err(Error::new(
            ErrorCode::Unknown,
            "Antigravity input may have applied and will not be resent",
        ));
        // Native write acceptance is transport delivery only. The event
        // owner acknowledges after committing correlated native evidence.
        let dispatched = self.client.dispatch_fenced_write(write, deadline).await;
        match dispatched {
            Ok(_) => wait_for_association(association, deadline, &turn).await,
            Err(error) if native_no_write(error.code.as_str()) => {
                match timeout_at(deadline, self.state.lock()).await {
                    Ok(mut state) => match state.withdraw_unwritten(op_id) {
                        Ok(()) => Err(error.with_where("plugin.antigravity.send.dispatch")),
                        Err(_) => unknown,
                    },
                    _ => unknown,
                }
            }
            // Retain the pending input and its fence: dispatch may have
            // happened, and neither this error nor the wait permits replay.
            Err(_) => unknown,
        }
    }

    pub async fn begin_steer(&mut self, params: AgentCommandParams) -> Result<SteerStart> {
        if params.request_id.is_some() || params.args.as_object().is_none_or(|args| args.len() != 1)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity steer accepts only args.text and an exact turn",
            ));
        }
        let turn_id = params
            .turn_id
            .as_deref()
            .filter(|turn| !turn.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Antigravity steer requires a captured turn",
                )
            })?;
        let text = params.input_text().ok_or_else(|| {
            Error::new(ErrorCode::Invalid, "Antigravity steer requires args.text")
        })?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Antigravity steer exceeds the text bound",
            ));
        }
        if text.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity steer text is empty",
            ));
        }
        if self.state.lock().await.contains_secret(text) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Antigravity steer contains a known credential",
            ));
        }
        let output = HookOutput::with_system_message(text.to_owned());
        if serde_json::to_vec(&output).map_or(true, |bytes| {
            bytes.len().saturating_add(1) > MAX_FRAME_BYTES
        }) {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Antigravity steer does not fit one PreInvocation response",
            ));
        }
        if params.command_id == self.start_command
            || self
                .stop
                .as_ref()
                .is_some_and(|stop| stop.0 == params.command_id)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity command id belongs to another operation",
            ));
        }
        if !self.ready_for_dispatch() || self.native.transport.process_exit_observed() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Antigravity steer session readiness is unresolved",
            ));
        }
        if self.steer_inflight.is_some() {
            return Err(Error::new(
                ErrorCode::Busy,
                "Antigravity already has a steer awaiting its native receipt",
            ));
        }

        let receiver = self.state.lock().await.arm_steer(
            params.command_id.clone(),
            turn_id.to_owned(),
            text.to_owned(),
        )?;
        self.steer_inflight = Some(0);
        Ok(SteerStart::Deferred(DeferredSteer {
            generation: self.generation,
            command_id: params.command_id,
            turn_id: turn_id.to_owned(),
            receiver,
        }))
    }

    pub fn settle_steer(
        &mut self,
        generation: i64,
        _command_id: &str,
        _turn_id: &str,
        outcome: Result<Value>,
    ) -> Result<Value> {
        if generation != self.generation {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity deferred steer receipt crossed generations",
            ));
        }
        if self.steer_inflight.is_none() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity steer receipt is not live",
            ));
        }
        self.steer_inflight = None;
        outcome
    }

    /// Interrupt the exact current Eliot turn via the ACP `session/cancel`
    /// notification. The notification proves dispatch only; this command
    /// then waits (bounded) for the prompt task's actual settlement of
    /// this exact turn, and only `cancelled` proves the interrupt.
    /// Generation/session/turn races (e.g. the turn already ended) surface
    /// through that settlement and snapshots, never through this command's
    /// ack.
    pub async fn interrupt(&mut self, params: AgentCommandParams) -> Result<Value> {
        if params.request_id.is_some()
            || !params.args.as_object().is_none_or(|args| args.is_empty())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity interrupt accepts no request target or args",
            ));
        }
        self.interrupt_turn(
            &params.command_id,
            params.turn_id.as_deref(),
            params.owner_control,
        )
        .await
    }

    async fn interrupt_turn(
        &mut self,
        op_id: &str,
        bound_turn: Option<&str>,
        owner_control: bool,
    ) -> Result<Value> {
        let until = Instant::now() + INTERRUPT_TIMEOUT;
        let bound_turn = bound_turn.filter(|id| !id.is_empty());
        let (turn_id, mut settlement) = {
            let state = timeout_at(until, self.state.lock()).await.map_err(|_| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Antigravity interrupt preparation timed out",
                )
            })?;
            if state.stopped || self.native.transport.process_exit_observed() {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Antigravity native session is closed",
                ));
            }
            let Some(turn_id) = bound_turn else {
                return eliot_plugin::session::idle_interrupt_result(
                    op_id,
                    owner_control
                        && self.ready_for_dispatch()
                        && state.active_turn().is_none()
                        && !state.source_unknown
                        && !state.batch_unknown,
                );
            };
            admit_cancel(&state, turn_id, owner_control)?;
            (turn_id, state.subscribe_settlement())
        };
        if op_id == self.start_command || self.stop.as_ref().is_some_and(|s| s.0 == op_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity command id belongs to another operation",
            ));
        }
        // Re-check the exact turn under the same lock discipline as send:
        // a turn that ended since the first check was never interrupted.
        let dispatched = timeout_at(
            until,
            self.cancel_turn(op_id, turn_id, owner_control, until),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Antigravity interrupt dispatch timed out",
            )
        })?;
        match dispatched {
            Ok(()) => {
                // Per the ACP cancellation contract, answer every pending
                // permission ask of this exact turn with `cancelled`
                // before waiting: the native cannot reach its cancelled
                // terminal while an ask is still open. Best-effort per
                // ask; the terminal below still decides the interrupt.
                // The notification write proves dispatch only, never
                // cancellation. Wait (bounded and lock-free)
                // for the prompt task's actual settlement of this exact
                // turn: only `cancelled` proves the interrupt; natural
                // completion, failure, or no settlement stay unknown.
                let cancelled = wait_for_status(&mut settlement, until, |current| {
                    current.as_ref().and_then(|(settled_turn, cancelled)| {
                        (settled_turn == turn_id).then_some(*cancelled)
                    })
                })
                .await;
                if cancelled.is_none() {
                    // Retain the original cancellation even if the Store is
                    // slow. The event owner may still receive the late reply.
                    let settle_until = until + Duration::from_secs(1);
                    let _ = timeout_at(settle_until, async {
                        let mut state = self.state.lock().await;
                        if let Err(error) = state.settle_unanswered_cancel(turn_id).await {
                            state.lose(&error.message).await;
                        }
                    })
                    .await;
                }
                let mut outcome =
                    interrupt_settlement_outcome("Antigravity", op_id, turn_id, cancelled)?;
                if owner_control {
                    outcome["interrupt_confirmed"] = json!(cancelled == Some(true));
                }
                Ok(outcome)
            }
            Err(error) if error.code == ErrorCode::NativeNotDispatched => Err(error),
            Err(error) if native_no_write(error.code.as_str()) => Ok(
                json!({"state": "rejected", "reason": "Antigravity interrupt was not dispatched"}),
            ),
            Err(error) => Err(self
                .client
                .diagnostic_error(error.with_code(ErrorCode::Unknown))),
        }
    }

    async fn cancel_turn(
        &mut self,
        command_id: &str,
        turn_id: &str,
        owner_control: bool,
        until: Instant,
    ) -> Result<()> {
        let mut state = self.state.lock().await;
        admit_cancel(&state, turn_id, owner_control)?;
        // Hold the event lock across write and latch so late asks observe intent.
        let dispatched = self
            .client
            .notify(
                "session/cancel",
                Some(json!({"sessionId": self.conversation})),
                until,
            )
            .await;
        if !matches!(&dispatched, Err(error) if native_no_write(error.code.as_str())) {
            state.latch_cancellation(command_id, Some(turn_id));
            state
                .answer_pending_cancelled(&self.client, command_id, Some(turn_id))
                .await;
        }
        dispatched
    }

    pub async fn snapshot(&self, params: AgentSnapshotParams) -> Result<Value> {
        let state = self.state.lock().await;
        let process_exited = self.native.transport.process_exit_observed();
        let stop = self.stop.as_ref().is_some_and(|s| s.0 == params.command_id);
        let session_selector = params.command_id == self.start_command;
        let live_turn = state
            .live_turn_for_command(&params.command_id)
            .or_else(|| state.latest_terminal_turn_for_command(&params.command_id));
        if !session_selector && !stop && live_turn.is_none() {
            return unknown_snapshot(&params, "Antigravity command identity is not live");
        }
        let turn = params.turn_id.as_deref().or(live_turn);
        if let (Some(requested), Some(bound)) = (params.turn_id.as_deref(), live_turn)
            && requested != bound
        {
            return unknown_snapshot(&params, "Antigravity snapshot turn binding is not live");
        }
        let last = state
            .last_turn
            .as_ref()
            .filter(|last| turn.is_none_or(|turn| last.turn_id == turn));
        let result_known = last.is_some_and(|last| last.terminal);
        let mut status = if state.stopped {
            "stopped"
        } else if state.source_unknown
            || process_exited
            || !self.ready_for_dispatch()
            || turn.is_some_and(|turn| state.native_unknown_turn_is(turn))
        {
            "unknown"
        } else if state.active_turn().is_some() {
            "busy"
        } else {
            "idle"
        };
        let mut active_turn = if state.stopped {
            None
        } else {
            state.active_turn()
        };
        let mut last_turn = serde_json::to_value(last).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Antigravity turn snapshot could not be encoded",
            )
        })?;
        // The universal status vocabulary names ACP `cancelled` `interrupted`;
        // `native_status` keeps the raw `stopReason`.
        if last_turn["status"] == "cancelled" {
            last_turn["status"] = json!("interrupted");
        }
        let evidence = params.turn_id.as_deref().and_then(|turn_id| {
            exact_turn_evidence(
                &state,
                &params.command_id,
                turn_id,
                session_selector,
                self.ready_for_dispatch() && !state.stopped && !process_exited,
                process_exited && self.task.as_ref().is_none_or(JoinHandle::is_finished),
            )
        });
        match evidence {
            Some(TurnEvidence::Running) => {
                last_turn = json!({"command_id": params.command_id, "turn_id": params.turn_id,
                    "status": "running", "terminal": false});
            }
            Some(TurnEvidence::NativeRunning) => {
                last_turn = json!({"turn_id": params.turn_id,
                    "status": "running", "terminal": false});
            }
            Some(TurnEvidence::NativeUnknown) => {
                status = "unknown";
                last_turn = json!({"turn_id": params.turn_id,
                    "status": "unknown", "terminal": false});
            }
            Some(TurnEvidence::NativeReadback) => {
                status = "unknown";
                active_turn = None;
            }
            Some(TurnEvidence::NativeTerminal) => {
                status = if state.stopped || process_exited {
                    "terminal"
                } else {
                    "idle"
                };
                active_turn = None;
            }
            Some(TurnEvidence::Terminal) => {
                // The exact reply ended the turn, even when a later write of
                // its projection failed: the session waits for input, or its
                // process has since ended.
                status = if state.stopped || process_exited {
                    "terminal"
                } else {
                    "idle"
                };
                active_turn = None;
            }
            Some(TurnEvidence::Exited) => {
                status = "lost";
                active_turn = None;
                last_turn = json!({"command_id": params.command_id, "turn_id": params.turn_id,
                    "status": "lost", "terminal": false});
            }
            None => {}
        }
        Ok(
            json!({"agent_id": self.agent, "generation": self.generation, "command_id": params.command_id,
            "state": status, "native_scope": self.scope, "native_ref": state.conversation,
            "active_turn": active_turn, "last_turn": last_turn,
            "source_unknown": state.source_unknown, "batch_unknown": state.batch_unknown,
            "process_exited": process_exited,
            "result_known": result_known, "usage": Value::Null,
            "turn_evidence": evidence.map(TurnEvidence::label),
            "diagnostics": self.client.diagnostic_error(Error::new(ErrorCode::Unknown, "")).diagnostics}),
        )
    }

    pub async fn stop(&mut self, params: AgentStopParams) -> Result<Value> {
        self.stop_operation(params.command_id).await
    }

    async fn stop_operation(&mut self, command_id: String) -> Result<Value> {
        if let Some((previous, result)) = &self.stop {
            if previous != &command_id {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity stop inputs changed after dispatch",
                ));
            }
            return result.clone();
        }
        if command_id == self.start_command {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity command id belongs to another operation",
            ));
        }
        self.stop = Some((
            command_id.clone(),
            Err(Error::new(
                ErrorCode::Unknown,
                "Antigravity stop is unresolved",
            )),
        ));
        // The router owns interrupt/wait and daemon force custody. This
        // adapter only closes the native session gracefully and verifies
        // source drain; force custody remains in the daemon.
        let closure = {
            let mut state = self.state.lock().await;
            state.stopping = true;
            state.close_pending_requests(None).await
        };
        if let Err(error) = closure {
            let error = self.client.diagnostic_error(error);
            self.stop = Some((command_id, Err(error.clone())));
            return Err(error);
        }
        let result = self
            .close_gracefully()
            .await
            .map(|()| json!({"state": "applied"}));
        self.stop = Some((command_id, result.clone()));
        result
    }

    pub async fn wait_for_native_exit(&mut self) {
        eliot_plugin::native_lifecycle::wait_for_native_exit(Some(&mut self.native.transport))
            .await;
    }

    /// Native EOF already settles fenced prompt/load and hook waiters. Drain
    /// that task before retiring; `ended` is reserved for actual native End.
    pub async fn retire_native_exit(&mut self) -> Result<()> {
        release_exited_config(
            self.native.transport.process_exit_observed(),
            &mut self.hook_config,
            &mut self.mcp_config,
        );
        let drained =
            eliot_plugin::native_lifecycle::drain_native_exit(&mut self.native.transport, async {
                if let Some(task) = self.task.as_mut() {
                    task.await.map_err(|_| {
                        Error::new(ErrorCode::Unknown, "Antigravity native event task failed")
                    })?;
                }
                Ok(())
            })
            .await;
        if let Some(task) = self.task.take()
            && !task.is_finished()
        {
            task.abort();
            let _ = task.await;
        }
        self.state.lock().await.cancel_pending_steer();
        self.readiness = Readiness::Unavailable;
        drained
    }

    pub async fn terminate(&mut self, force: bool) -> Result<()> {
        self.terminate_inner(force, false).await
    }

    async fn close_gracefully(&mut self) -> Result<()> {
        self.terminate_inner(false, true).await
    }

    async fn terminate_inner(&mut self, force: bool, graceful: bool) -> Result<()> {
        if self.readiness == Readiness::ConfigureUnknown {
            self.readiness = Readiness::Unavailable;
        }
        {
            let mut state = self.state.lock().await;
            state.stopping = true;
            state.cancel_pending_steer();
        }
        let deadline = Instant::now() + TIMEOUT;
        if self.ready_for_dispatch() && !self.conversation.is_empty() {
            let _ = self
                .client
                .call(
                    "session/close",
                    json!({"sessionId": self.conversation}),
                    Instant::now() + CLOSE_TIMEOUT,
                )
                .await;
        }
        let process_exit = if graceful {
            self.native.close_gracefully(deadline).await
        } else {
            self.native.terminate(force, deadline).await
        };
        // Output drain can fail after the owned child has exited. Release only
        // the staged files; the event task still owns its callbacks and receipts.
        release_exited_config(
            self.native.transport.process_exit_observed(),
            &mut self.hook_config,
            &mut self.mcp_config,
        );
        process_exit.map_err(|error| {
            self.client
                .diagnostic_error(error.with_code(ErrorCode::Unknown))
        })?;
        if let Some(task) = self.task.as_mut() {
            timeout_at(deadline, task)
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Antigravity event drain deadline elapsed",
                    )
                })?
                .map_err(|_| Error::new(ErrorCode::Unknown, "Antigravity event reader failed"))?;
            self.task = None;
        }
        if self.ready_for_dispatch() {
            let mut state = self.state.lock().await;
            state.ended().await?;
        }
        self.readiness = Readiness::Unavailable;
        Ok(())
    }
}

/// What the ACP stream and process waiter proved about the exact turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TurnEvidence {
    /// The fenced `session/prompt` awaits its reply on a healthy stream.
    Running,
    /// The exact turn's `session/prompt` reply settled it.
    Terminal,
    /// The exact native `Stop` hook and ordered `session/list` settled it.
    NativeTerminal,
    /// A commandless native run remains open on the exact session.
    NativeRunning,
    /// Cancellation ended without a native terminal.
    NativeUnknown,
    /// A `Stop` arrived after the run was already retained as unknown.
    NativeReadback,
    /// The process exited and the drained stream held no reply.
    Exited,
}

impl TurnEvidence {
    fn label(self) -> &'static str {
        match self {
            Self::Running => "acp session/prompt pending",
            Self::Terminal => "acp session/prompt stopReason",
            Self::NativeTerminal => "antigravity Stop hook behind session/list",
            Self::NativeRunning => "antigravity PreInvocation run open",
            Self::NativeUnknown => "antigravity cancel without native terminal",
            Self::NativeReadback => "antigravity Stop readback after unknown",
            Self::Exited => "process exit with drained acp stream and no session/prompt reply",
        }
    }
}

/// Exact-turn facts from the ACP stream itself: ACP has no turn-status read,
/// so the fenced `session/prompt` call and its retained reply are the native
/// evidence. `live`: ready, not stopped, no observed exit. `drained_exit`:
/// the exit was observed and all stdout was consumed.
pub(crate) fn exact_turn_evidence(
    state: &events::State,
    command_id: &str,
    turn_id: &str,
    session_selector: bool,
    live: bool,
    drained_exit: bool,
) -> Option<TurnEvidence> {
    if session_selector && state.native_unknown_turn_is(turn_id) {
        if state
            .last_turn
            .as_ref()
            .is_some_and(|last| last.turn_id == turn_id && last.terminal)
        {
            return Some(TurnEvidence::NativeReadback);
        }
        return Some(TurnEvidence::NativeUnknown);
    }
    if let Some(last) = state
        .last_turn
        .as_ref()
        .filter(|last| last.turn_id == turn_id)
    {
        if !last.terminal {
            return None;
        }
        return match last.command_id.as_deref() {
            Some(bound) if bound == command_id => Some(TurnEvidence::Terminal),
            None if session_selector => Some(TurnEvidence::NativeTerminal),
            _ => None,
        };
    }
    if session_selector && live && state.native_run_is(turn_id) {
        return Some(TurnEvidence::NativeRunning);
    }
    if live && state.prompt_outstanding(command_id, turn_id) {
        return Some(TurnEvidence::Running);
    }
    // No `session/prompt` reply settled the prepared turn before the exit.
    (drained_exit
        && !state.stopped
        && (state.pending_is(command_id, turn_id)
            || (session_selector && state.native_run_is(turn_id))))
    .then_some(TurnEvidence::Exited)
}

pub(crate) fn unknown_steer(command_id: &str, turn_id: &str, reason: &str) -> Value {
    json!({
        "state": "unknown",
        "command_id": command_id,
        "turn_id": turn_id,
        "mechanism": events::STEER_MECHANISM,
        "native_hook": "PreInvocation",
        "reason": reason,
    })
}

pub(crate) fn hook_helper_path() -> Result<PathBuf> {
    let helper = std::env::current_exe()
        .map_err(|_| Error::new(ErrorCode::IoError, "Could not locate the Eliot hook helper"))?;
    if !helper.is_absolute() || !helper.is_file() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Eliot hook helper path is not an existing absolute executable",
        ));
    }
    Ok(helper)
}

/// Stage the dedicated hook-discovery root for one generation: a sibling of
/// the private instance directory holding nothing but `.agents/hooks.json`
/// (no tokens, logs, state, or sockets). The native CLI discovers hooks
/// through `--add-dir`, so this root — never the instance directory — is
/// the only `--add-dir` value. Both fresh starts and resumed sessions stage
/// a new root on this same path; hook delivery itself is unchanged.
///
/// The stored root is a plain absolute path: on Windows, canonicalization
/// adds the verbatim `\\?\` prefix, which the native CLI turns into an
/// invalid `file://` URL escape and rejects, silently dropping the whole
/// discovery root (and its hooks). Stripping the prefix names the identical
/// directory, so staging, containment and cleanup are unaffected.
pub(crate) fn stage_hook_config(
    instance_dir: &Path,
    workspace: &Path,
    helper: &Path,
    data_dir: &Path,
) -> Result<HookConfigGuard> {
    let command = hook_command(helper)?;
    let private_root = fs::canonicalize(instance_dir).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "Antigravity private instance directory is unavailable",
        )
    })?;
    let workspace = fs::canonicalize(workspace).map_err(|_| {
        Error::new(
            ErrorCode::ProfileError,
            "Antigravity workspace is unavailable",
        )
    })?;
    if private_root.starts_with(&workspace) || workspace.starts_with(&private_root) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity private instance directory overlaps its workspace",
        ));
    }
    let parent = private_root.parent().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Antigravity private instance directory has no parent",
        )
    })?;
    let basename = private_root.file_name().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Antigravity private instance directory has no name",
        )
    })?;
    let mut root_name = basename.to_owned();
    root_name.push("-hooks");
    let root = parent.join(root_name);
    // Fail closed on a pre-existing directory: never reuse or merge into an
    // unowned root.
    if fs::create_dir(&root).is_err() {
        return Err(Error::new(
            ErrorCode::IoError,
            "Could not create the owned Antigravity hook discovery directory",
        ));
    }
    let root = match fs::canonicalize(&root) {
        Ok(path) if path.is_dir() && path.starts_with(parent) => path,
        _ => {
            let _ = fs::remove_dir(&root);
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity hook discovery directory is not contained by its parent",
            ));
        }
    };
    if root.starts_with(&workspace) || workspace.starts_with(&root) {
        let _ = fs::remove_dir(&root);
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity hook discovery directory overlaps its workspace",
        ));
    }

    let agents_dir = root.join(".agents");
    let remove_agents_dir = match fs::create_dir(&agents_dir) {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(_) => {
            let _ = fs::remove_dir(&root);
            return Err(Error::new(
                ErrorCode::IoError,
                "Could not create the private Antigravity hooks directory",
            ));
        }
    };
    let agents_dir = match fs::canonicalize(&agents_dir) {
        Ok(path) if path.is_dir() && path.starts_with(&root) => path,
        _ => {
            if remove_agents_dir {
                let _ = fs::remove_dir(&agents_dir);
            }
            let _ = fs::remove_dir(&root);
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity hooks directory is not contained by its hook discovery root",
            ));
        }
    };

    let config = hooks::hooks_json(hooks::DEFAULT_HOOK_NAME, &command);
    let mut bytes = match serde_json::to_vec(&config) {
        Ok(bytes) => bytes,
        Err(_) => {
            if remove_agents_dir {
                let _ = fs::remove_dir(&agents_dir);
            }
            let _ = fs::remove_dir(&root);
            return Err(Error::new(
                ErrorCode::Internal,
                "Could not encode Antigravity hook config",
            ));
        }
    };
    bytes.push(b'\n');
    let path = agents_dir.join("hooks.json");
    if let Err(error) = eliot_plugin::install::write_new_file(
        &path,
        &bytes,
        || {
            Error::new(
                ErrorCode::IoError,
                "Could not create the owned Antigravity hook config",
            )
        },
        || {
            Error::new(
                ErrorCode::IoError,
                "Could not write the owned Antigravity hook config",
            )
        },
    ) {
        if remove_agents_dir {
            let _ = fs::remove_dir(&agents_dir);
        }
        let _ = fs::remove_dir(&root);
        return Err(error);
    }
    // The bundled coordination skill rides the same discovery root:
    // `.agents/skills/eliot-swarm/` beside `hooks.json`, both
    // daemon-authored static files, never instance state. A CLI that
    // discovers skills from its `--add-dir` roots loads it natively; the
    // checkout and the global skill locations stay untouched. A missing
    // canonical copy fails the start rather than starting an Agent that
    // believes it has no skill.
    let skill_source = skill::skill_dir(data_dir);
    let skills_dir = agents_dir.join("skills");
    let skill_dir = skills_dir.join(skill::SKILL_NAME);
    let mut skill_dirs = Vec::new();
    let mut skill_files = Vec::new();
    let skill_result = (|| {
        for dir in [&skills_dir, &skill_dir] {
            if fs::create_dir(dir).is_err() {
                return Err(Error::new(
                    ErrorCode::IoError,
                    "Could not create the owned Antigravity skill directory",
                ));
            }
            skill_dirs.push(dir.clone());
        }
        skill_dirs.reverse();
        for file in [skill::SKILL_FILE, skill::SKILL_REFERENCE_FILE] {
            let text = skill::read_skill_file(&skill_source.join(file)).map_err(|_| {
                Error::new(
                    ErrorCode::SkillUnavailable,
                    "Antigravity skill source is unavailable; the daemon did not materialize it",
                )
            })?;
            let target = skill_dir.join(file);
            eliot_plugin::install::write_new_file(
                &target,
                text.as_bytes(),
                || {
                    Error::new(
                        ErrorCode::IoError,
                        "Could not create the owned Antigravity skill file",
                    )
                },
                || {
                    Error::new(
                        ErrorCode::IoError,
                        "Could not write the owned Antigravity skill file",
                    )
                },
            )?;
            skill_files.push(target);
        }
        Ok(())
    })();
    if let Err(error) = skill_result {
        for file in &skill_files {
            let _ = fs::remove_file(file);
        }
        for dir in &skill_dirs {
            let _ = fs::remove_dir(dir);
        }
        let _ = fs::remove_file(&path);
        if remove_agents_dir {
            let _ = fs::remove_dir(&agents_dir);
        }
        let _ = fs::remove_dir(&root);
        return Err(error);
    }
    // The filesystem work above ran on the canonical (possibly verbatim)
    // paths naming these same files; store the plain spelling so `--add-dir`
    // and diagnostics carry a path the native CLI can load. Deriving both
    // from the stripped root keeps the guard consistent by construction.
    let root = without_verbatim_prefix(&root);
    let agents_dir = root.join(".agents");
    let path = agents_dir.join("hooks.json");
    let skills_dir = agents_dir.join("skills");
    let skill_dir = skills_dir.join(skill::SKILL_NAME);
    let skill_files = [skill::SKILL_FILE, skill::SKILL_REFERENCE_FILE]
        .into_iter()
        .map(|file| skill_dir.join(file))
        .collect();
    Ok(HookConfigGuard(Some(OwnedHookConfig {
        path,
        root,
        remove_agents_dir,
        remove_root: true,
        skill_files,
        skill_dirs: vec![skill_dir, skills_dir],
    })))
}

/// Strip the Windows verbatim path prefix (`\\?\`, including the long-UNC
/// `\\?\UNC\` form) so a canonicalized directory can be handed to native
/// tooling that builds `file://` URLs from its roots: AGY 1.5.3 rejects the
/// escaped `?` and drops the whole root, with its hooks, without firing.
/// The stripped path names the identical directory on Windows; elsewhere,
/// and for non-UTF-8 paths, this is the identity.
pub(crate) fn without_verbatim_prefix(path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let Some(text) = path.as_os_str().to_str() else {
            return path.to_owned();
        };
        if let Some(unc) = text.strip_prefix(r"\\?\UNC\") {
            return PathBuf::from(format!(r"\\{unc}"));
        }
        if let Some(plain) = text.strip_prefix(r"\\?\") {
            return PathBuf::from(plain);
        }
        path.to_owned()
    }
    #[cfg(not(windows))]
    {
        path.to_owned()
    }
}

fn hook_command(helper: &Path) -> Result<String> {
    let executable = helper
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "Eliot hook helper path is not UTF-8"))?;
    // The pinned AGY Windows log shows literal `\"...\"` tokens are not
    // recognized by its command executor. Emit an unquoted bare path only
    // when it has no whitespace or shell metacharacters; other paths stay
    // explicitly unsupported until the vendor's quoting rules are proven.
    let unsafe_token = executable.chars().any(|character| {
        character.is_whitespace()
            || if cfg!(windows) {
                matches!(
                    character,
                    '&' | '|' | '<' | '>' | '^' | '%' | '!' | '(' | ')' | '"'
                )
            } else {
                matches!(
                    character,
                    '&' | '|'
                        | '<'
                        | '>'
                        | ';'
                        | '$'
                        | '`'
                        | '\''
                        | '"'
                        | '*'
                        | '?'
                        | '['
                        | ']'
                        | '#'
                        | '('
                        | ')'
                )
            }
    });
    if unsafe_token {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Antigravity hook executable path contains unqualified command characters",
        ));
    }
    Ok(format!("{executable} plugin antigravity-hook"))
}

fn release_exited_config(
    process_exit_observed: bool,
    hooks: &mut Option<OwnedHookConfig>,
    mcp: &mut Option<crate::mcp::OwnedConfig>,
) {
    if process_exit_observed {
        if let Some(config) = hooks.take() {
            remove_hook_config(&config);
        }
        mcp.take();
    }
}

fn remove_hook_config(config: &OwnedHookConfig) {
    for file in &config.skill_files {
        let _ = fs::remove_file(file);
    }
    // `remove_dir` only removes an empty directory, so unexpected content
    // is left in place rather than deleted.
    for dir in &config.skill_dirs {
        let _ = fs::remove_dir(dir);
    }
    let _ = fs::remove_file(&config.path);
    if config.remove_agents_dir
        && let Some(parent) = config.path.parent()
    {
        let _ = fs::remove_dir(parent);
    }
    // `remove_dir` only removes an empty directory, so an unexpected
    // non-empty root is left in place rather than deleted.
    if config.remove_root {
        let _ = fs::remove_dir(&config.root);
    }
}

#[cfg(test)]
mod owner_rules_extension_tests {
    use super::*;

    #[test]
    fn append_requires_the_native_boolean_opt_in() {
        let mut init = InitializeResult {
            protocol_version: 1,
            agent_capabilities: json!({}),
        };
        assert_eq!(owner_rules_session_meta(&init, None).unwrap(), None);
        assert_eq!(
            owner_rules_session_meta(&init, Some("fixture rules"))
                .unwrap_err()
                .code,
            ErrorCode::OwnerRulesUnavailable,
        );
        for invalid in [json!(false), json!("true")] {
            init.agent_capabilities =
                json!({"_meta":{"antigravity":{"systemPrompt":{"append":invalid}}}});
            assert_eq!(
                owner_rules_session_meta(&init, Some("fixture rules"))
                    .unwrap_err()
                    .code,
                ErrorCode::OwnerRulesUnavailable,
            );
        }
        init.agent_capabilities = json!({"_meta":{"antigravity":{"systemPrompt":{"append":true}}}});
        assert_eq!(
            owner_rules_session_meta(&init, Some("fixture rules")).unwrap(),
            Some(json!({"antigravity":{"systemPrompt":{"append":"fixture rules"}}})),
        );
    }
}

#[cfg(test)]
mod native_exit_config_tests {
    use super::*;

    #[test]
    fn owned_configs_follow_confirmed_exit_without_touching_retained_content() {
        struct Scratch(PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) {
                for leaf in [
                    "hooks/hook.json",
                    "mcp/config/mcp_config.json",
                    "mcp/retained.json",
                ] {
                    let _ = fs::remove_file(self.0.join(leaf));
                }
                for dir in ["hooks", "mcp/config", "mcp"] {
                    let _ = fs::remove_dir(self.0.join(dir));
                }
                let _ = fs::remove_dir(&self.0);
            }
        }

        let path =
            std::env::temp_dir().join(format!("swarm-exit-config-{}", ulid::Ulid::generate()));
        fs::create_dir(&path).unwrap();
        let root = Scratch(path);
        let hooks_root = root.0.join("hooks");
        let mcp_root = root.0.join("mcp");
        let hook_file = hooks_root.join("hook.json");
        let mcp_dir = mcp_root.join("config");
        let mcp_file = mcp_dir.join(crate::mcp::MCP_CONFIG_FILE);
        let retained = mcp_root.join("retained.json");
        fs::create_dir(&hooks_root).unwrap();
        fs::create_dir_all(&mcp_dir).unwrap();
        for path in [&hook_file, &mcp_file, &retained] {
            fs::write(path, b"{}").unwrap();
        }
        let mut hooks = Some(OwnedHookConfig {
            path: hook_file.clone(),
            root: hooks_root,
            remove_agents_dir: false,
            remove_root: true,
            skill_files: vec![],
            skill_dirs: vec![],
        });
        let mut mcp = Some(crate::mcp::owned_config_fixture(mcp_root));

        release_exited_config(false, &mut hooks, &mut mcp);
        assert!(hooks.is_some() && mcp.is_some());
        assert!(hook_file.is_file() && mcp_file.is_file());
        release_exited_config(true, &mut hooks, &mut mcp);
        assert!(hooks.is_none() && mcp.is_none());
        assert!(!hook_file.exists() && !mcp_file.exists());
        assert_eq!(fs::read(retained).unwrap(), b"{}");
    }
}

#[cfg(all(test, unix))]
mod retained_start_identity_tests {
    use super::*;
    use eliot_core::SecretPolicy;
    use eliot_plugin::{Peer, native_stdio::NativeLaunch};

    #[tokio::test]
    async fn configure_unknown_keeps_only_the_exact_live_agent_start_identity() {
        let child = AgyProcess::spawn(
            NativeLaunch {
                program: "/bin/sh".into(),
                args: vec!["-c".into(), "IFS= read -r line && exit 19; exit 0".into()],
                cwd: std::env::temp_dir(),
                environment: vec![],
            },
            SecretPolicy::new([] as [&str; 0]),
        )
        .await
        .unwrap();
        let (wire, _host) = tokio::io::duplex(1024);
        let (reader, writer) = tokio::io::split(wire);
        let peer = Peer::from_io(reader, writer);
        let state = events::State::new(
            peer.client(),
            "fixture".into(),
            "fixture-agent".into(),
            1,
            SecretPolicy::new([] as [&str; 0]),
            "fixture-session".into(),
            std::env::temp_dir().to_string_lossy().into_owned(),
        );
        let mut session = Session {
            agent: "fixture-agent".into(),
            generation: 1,
            start_command: "fixture-start".into(),
            scope: "fixture-scope".into(),
            conversation: "fixture-session".into(),
            client: child.client(),
            stream: child.stream_state(),
            native: child,
            state: Arc::new(Mutex::new(state)),
            frames: None,
            task: None,
            hooks: None,
            hook_config: None,
            mcp_config: None,
            readiness: Readiness::Unavailable,
            steer_inflight: None,
            stop: None,
            advertised_models: vec![],
            advertised_levels: vec![],
            current_base: "fixture-model".into(),
            current_level: None,
        };

        let exact = Some(("fixture-scope", "fixture-session"));
        assert_eq!(session.runtime_agent_start_identity("fixture-start"), None);
        session.readiness = Readiness::Ready;
        assert_eq!(session.runtime_start_identity("fixture-start"), exact);
        session.readiness = Readiness::ConfigureUnknown;
        assert_eq!(session.runtime_agent_start_identity("fixture-start"), exact);
        assert_eq!(session.runtime_agent_start_identity("other-start"), None);
        assert_eq!(session.runtime_start_identity("fixture-start"), None);
        assert!(!session.ready_for_dispatch());
        session.stop = Some(("fixture-stop".into(), Ok(Value::Null)));
        assert_eq!(session.runtime_agent_start_identity("fixture-start"), None);
        session.stop = None;

        let status = session
            .native
            .close_gracefully(Instant::now() + Duration::from_secs(3))
            .await
            .unwrap();
        assert!(status.success());
        assert!(session.native.transport.process_exit_observed());
        assert_eq!(session.runtime_agent_start_identity("fixture-start"), None);
    }
}

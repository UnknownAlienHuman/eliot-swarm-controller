use eliot_core::ErrorCode;
use std::{sync::Arc, time::Duration};

use crate::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    MAX_FRAME_BYTES, MAX_TEXT_BYTES, PeerClient,
    acp::{
        ClientInfo, InitializeParams as AcpInitialize, SessionLoadParams, SessionNewParams,
        SessionResumeParams,
    },
    event_actor::wait_for_status,
    native_transport::process_birth_boundary,
    session::{
        ModelSelection, begin_stop, interrupt_settlement_outcome, native_no_write,
        register_native_process, stop_owned_session, unknown_snapshot, with_claimed_context,
        with_context_points, with_model_catalogue_diagnostic,
    },
};
use eliot_core::{Error, FailureOrigin, InjectPoint, Result, TaskAttemptStartParams};
use serde_json::{Value, json};
use tokio::{
    sync::{Mutex, oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

use super::{
    events::{self, Shared},
    hooks::{self, HookOutput, HookServer},
    host::TIMEOUT,
    native::{
        AcpChannel, AcpProcess, ConfigOption, FencedKind, InitializeResult, LoadSessionResult,
        PreparedFencedCall, SessionResult, SetConfigOptionResult, StreamState, prompt_params,
    },
    vendor::{AcpPlan, CANCEL_TURN_REFUSAL, OwnedNativeConfig, vendor},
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
                format!(
                    "{} could not establish a new hook birth tick",
                    super::vendor::label()
                ),
            ));
        }
        crate::retry::wait_until(Some((now + Duration::from_millis(2)).min(until))).await;
    }
    Ok(())
}

fn admit_cancel(state: &events::State, turn_id: &str, owner_control: bool) -> Result<()> {
    if !owner_control && (state.source_unknown || state.batch_unknown) {
        return Err(Error::new(
            ErrorCode::Unknown,
            format!(
                "{} cannot confirm the cancel target while source or batch evidence is unresolved",
                super::vendor::label()
            ),
        ));
    }
    if state
        .active_turn()
        .map_or(!owner_control, |active| active != turn_id)
    {
        return Err(Error::new(
            ErrorCode::NativeNotDispatched,
            CANCEL_TURN_REFUSAL,
        ));
    }
    Ok(())
}

async fn wait_for_association(
    association: oneshot::Receiver<Result<Value>>,
    deadline: Instant,
) -> Result<Value> {
    match timeout_at(deadline, association).await {
        Ok(Ok(Ok(receipt))) => Ok(receipt),
        Ok(Ok(Err(error))) if error.code == ErrorCode::NativeRejected => Ok(json!({
            "state": "rejected",
            "code": error.code,
            "message": format!("{} rejected the prompt before admission", super::vendor::label()),
            "where": error.failure_where,
            "origin": "harness",
        })),
        _ => Err(Error::new(
            ErrorCode::Unknown,
            format!(
                "{} input association is unconfirmed; input will not be resent",
                super::vendor::label()
            ),
        )),
    }
}

fn send_preparation_error(error: Error) -> Error {
    error
        .with_code(ErrorCode::NativeNotDispatched)
        .with_where(super::vendor::site("send.prepare"))
}

pub(crate) struct DeferredControl {
    pub generation: i64,
    pub verb: AgentCommandVerb,
    pub command_id: String,
    pub turn_id: String,
    pub receiver: oneshot::Receiver<Result<Value>>,
}

pub(crate) enum DispatchOutcome {
    Immediate(Value),
    Deferred(DeferredControl),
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
    Stopped,
    /// The original start was acknowledged, but a later control write is unresolved.
    ControlUnknown,
}

pub(crate) struct Session {
    pub agent: String,
    pub generation: i64,
    start_command: String,
    scope: String,
    conversation: String,
    native: AcpProcess,
    client: AcpChannel,
    state: Shared,
    stream: watch::Receiver<StreamState>,
    event_task: Result<Option<JoinHandle<()>>>,
    hooks: Option<HookServer>,
    hook_config: Option<Box<dyn OwnedNativeConfig>>,
    mcp_config: Option<Box<dyn OwnedNativeConfig>>,
    readiness: Readiness,
    steer_inflight: Option<i64>,
    stop: Option<String>,
    /// Advertised `model` option values from the latest session open
    /// (`session/new` or `session/load` result), refreshed on resume.
    /// Required writes must name one of these; anything else rejects
    /// before any native write.
    advertised_models: Vec<String>,
    model_scope: Option<Vec<String>>,
    steering: bool,
    /// Advertised `thought_level` option values, refreshed like the models.
    advertised_levels: Vec<String>,
    /// Tracked native selectors: the base model id and thought level this
    /// session runs. Initialized from the effective start target (frozen
    /// profile or inherited overlay) and advanced only by verified
    /// configures, so an effort-only configure keeps the current base.
    current_base: String,
    current_level: Option<String>,
}

impl Drop for Session {
    fn drop(&mut self) {
        // A cancelled shutdown can drop the session at any await point.
        release_exited_config(
            self.native.transport.process_exit_observed(),
            &mut self.hook_config,
            &mut self.mcp_config,
        );
        // The native process may still read files it was not seen to leave.
        for config in [self.hook_config.take(), self.mcp_config.take()]
            .into_iter()
            .flatten()
        {
            config.release(false);
        }
    }
}

impl Session {
    pub async fn catalogue(&self) -> Result<Vec<eliot_core::api::HarnessModelEntry>> {
        if !self.ready_for_dispatch() || *self.stream.borrow() != StreamState::Open {
            return Err(Error::new(
                ErrorCode::BadState,
                "ACP session catalogue is unavailable",
            ));
        }
        let mut models = self.state.lock().await.catalogue.clone();
        if let Some(scope) = &self.model_scope {
            models.retain(|m| scope.contains(&m.id));
        }
        Ok(models)
    }

    async fn refresh_advertised_options(&mut self, options: &[ConfigOption]) {
        if let Some(ext) = super::vendor::extensions() {
            self.state.lock().await.catalogue = (ext.catalogue)(options);
        }
        self.advertised_models = advertised_option_values(Some(options), "model");
        self.advertised_levels = advertised_option_values(Some(options), vendor().effort_option);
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
        if !matches!(self.readiness, Readiness::Ready | Readiness::ControlUnknown)
            || self.native.transport.process_exit_observed()
            || self.scope.is_empty()
            || self.conversation.is_empty()
        {
            return None;
        }
        self.open_start_identity(start)
    }

    pub async fn spawn(
        params: &AgentStartParams,
        plan: &dyn AcpPlan,
        peer: &PeerClient,
        credential: &str,
        hooks: Option<(Box<dyn OwnedNativeConfig>, HookServer)>,
        mcp_config: Option<Box<dyn OwnedNativeConfig>>,
    ) -> Result<Self> {
        let mut environment = plan.launch().environment.clone();
        let (hook_config, hooks) = match hooks {
            Some((hook_config, hooks)) => {
                let reserved = [
                    hooks::ENV_HOOK_HELPER,
                    hooks::ENV_HOOK_ENDPOINT,
                    hooks::ENV_HOOK_TOKEN,
                ];
                if environment.iter().any(|(name, _)| {
                    reserved
                        .iter()
                        .any(|reserved| name == std::ffi::OsStr::new(reserved))
                }) {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        format!(
                            "{} hook environment names are reserved for this generation",
                            vendor().label
                        ),
                    ));
                }
                if hook_config.root() != plan.hook_discovery() {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        format!(
                            "{} hook discovery root changed after staging",
                            vendor().label
                        ),
                    ));
                }
                let helper = hooks::hook_helper_path()?;
                environment.extend(hooks.endpoint_env());
                environment.push((hooks::ENV_HOOK_HELPER.into(), helper.into_os_string()));
                (Some(hook_config), Some(hooks))
            }
            None => (None, None),
        };
        let launch = crate::native_stdio::NativeLaunch {
            program: plan.launch().program.clone(),
            args: plan.launch().args.clone(),
            cwd: plan.launch().cwd.clone(),
            environment,
        };
        let native = AcpProcess::spawn(launch, plan.policy().clone()).await?;
        let client = native.client();
        let stream = native.stream_state();
        let mut state = events::State::new(
            peer.clone(),
            credential.into(),
            params.agent_id.clone(),
            params.generation,
            plan.policy().clone(),
            String::new(),
            plan.launch().cwd.to_string_lossy().into_owned(),
        );
        state.bind_runtime_quota(plan.launch());
        let state = Arc::new(Mutex::new(state));
        // Tracked selectors start at the effective start target (frozen
        // profile or inherited overlay); the advertised sets fill in once
        // the session opens and refresh on every resume.
        let (effective_base, effective_level) = plan.effective_target();
        Ok(Self {
            agent: params.agent_id.clone(),
            generation: params.generation,
            start_command: params.command_id.clone(),
            scope: plan.scope().to_owned(),
            conversation: String::new(),
            native,
            client,
            state,
            stream,
            event_task: Ok(None),
            hooks,
            hook_config,
            mcp_config,
            readiness: Readiness::Unavailable,
            steer_inflight: None,
            steering: false,
            stop: None,
            advertised_models: Vec::new(),
            model_scope: plan.model_scope(),
            advertised_levels: Vec::new(),
            current_base: effective_base,
            current_level: effective_level,
        })
    }

    pub async fn start(
        &mut self,
        plan: &dyn AcpPlan,
        peer: &PeerClient,
        credential: &str,
        owner_rules: Option<&str>,
        start_deadline: Instant,
    ) -> Result<Value> {
        let task = self.state.lock().await.is_task();
        if !task {
            register_native_process(
                peer,
                credential,
                &self.agent,
                self.generation,
                self.native.pid(),
                super::vendor::label(),
                "ACP",
                "conversation",
                TIMEOUT.min(start_deadline.saturating_duration_since(Instant::now())),
            )
            .await?;
        }
        // The continuous ordered event processor must own the frame
        // channel before any fenced dispatch: the load reply (and its
        // preceding history) is consumed here, in wire order. For a
        // fresh session the conversation id binds after creation; for
        // resume it binds before load dispatch below.
        let frames = self.native.take_frames()?;
        let hooks = self.hooks.take();
        self.event_task = Ok(Some(events::spawn(
            frames,
            self.stream.clone(),
            self.state.clone(),
            self.client.clone(),
            hooks,
        )));
        let deadline = (Instant::now() + TIMEOUT).min(start_deadline);
        let mut capabilities = json!({
            "fs": {"readTextFile": false, "writeTextFile": false},
            "terminal": false,
            "auth": {"terminal": false},
        });
        if super::vendor::extensions().is_some() {
            capabilities["elicitation"] = json!({"form":{}});
        }
        let init_value = self
            .client
            .call(
                "initialize",
                json!(AcpInitialize {
                    protocol_version: 1,
                    client_capabilities: capabilities,
                    client_info: ClientInfo {
                        name: vendor().client_name,
                        version: env!("CARGO_PKG_VERSION")
                    },
                }),
                deadline,
            )
            .await?;
        self.steering = init_value.pointer("/_meta/steering/supported") == Some(&Value::Bool(true));
        let init: InitializeResult = serde_json::from_value(init_value).map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                format!(
                    "{} ACP initialize response did not match its envelope",
                    super::vendor::label()
                ),
            )
        })?;
        if init.protocol_version != 1 {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("{} did not negotiate ACP v1", super::vendor::label()),
            ));
        }
        let owner_rules_meta = (vendor().owner_rules_meta)(&init, owner_rules)?;
        if (task || plan.resume().is_some()) && !init.supports_load() && !init.supports_resume() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!(
                    "{} ACP agent does not advertise session load or resume",
                    super::vendor::label()
                ),
            ));
        }
        let mcp_servers = match plan.mcp_server_entry()? {
            Value::Null => Vec::new(),
            entry => vec![entry],
        };
        let session = if let Some(resume) = plan.resume() {
            // The load reply is fenced in wire order behind the history
            // replay it precedes: the event task discards validated
            // matching-session history until that reply is consumed, and
            // only then publishes the outcome here. Never gate on the
            // bare RPC return, which can overtake queued history.
            let resume_method = if init.supports_resume() {
                "session/resume"
            } else {
                "session/load"
            };
            let resume_params = if init.supports_resume() {
                json!(SessionResumeParams {
                    cwd: json!(plan.launch().cwd),
                    mcp_servers,
                    session_id: resume.to_owned(),
                    meta: owner_rules_meta.clone(),
                })
            } else {
                json!(SessionLoadParams {
                    cwd: json!(plan.launch().cwd),
                    mcp_servers,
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
                        format!(
                            "{} load registration changed request identity",
                            super::vendor::label()
                        ),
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
                        format!("{} ACP load reply deadline elapsed", super::vendor::label()),
                    )
                })
                .and_then(|changed| {
                    changed.map_err(|_| {
                        Error::new(
                            ErrorCode::Unknown,
                            format!("{} ACP load outcome is unknown", super::vendor::label()),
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
                    format!("{} ACP load outcome is unknown", super::vendor::label()),
                )
            })?;
            if outcome_id != request_id {
                self.state.lock().await.abort_load(&request_id);
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    format!(
                        "{} load outcome changed request identity",
                        super::vendor::label()
                    ),
                ));
            }
            let loaded = loaded?;
            // Both load and resume bind the requested id by this correlated
            // call. If an Agent echoes one, it must be the exact retained id.
            let loaded: LoadSessionResult = serde_json::from_value(loaded).map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "{} ACP session restore response did not match its envelope",
                        super::vendor::label()
                    ),
                )
            })?;
            if loaded
                .session_id
                .as_deref()
                .is_some_and(|session_id| session_id != resume)
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    format!(
                        "{} ACP session restore returned a different conversation",
                        super::vendor::label()
                    ),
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
                        cwd: json!(plan.launch().cwd),
                        mcp_servers,
                        meta: owner_rules_meta,
                    }),
                    deadline,
                )
                .await?;
            serde_json::from_value(created).map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "{} ACP session response did not match its envelope",
                        super::vendor::label()
                    ),
                )
            })?
        };
        plan.verify_mcp(start_deadline).await?;
        let deadline = (Instant::now() + TIMEOUT).min(start_deadline);
        let mut effective = plan.check_session(&init, &session)?;
        self.current_base = effective
            .get("model")
            .and_then(Value::as_str)
            .filter(|model| !model.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "{} effective model was not read back",
                        super::vendor::label()
                    ),
                )
            })?
            .to_owned();
        self.current_level = effective
            .get("thought_level")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let effort_option = vendor().effort_option;
        // Keep the advertised values as metadata for the observed selectors.
        self.refresh_advertised_options(session.config_options.as_deref().unwrap_or_default())
            .await;
        let config_writes = plan.config_writes();
        let catalogue_omits_model = config_writes
            .iter()
            .any(|(key, value)| key == "model" && !self.advertised_models.contains(value));
        self.conversation = session.session_id.clone();
        {
            let mut state = self.state.lock().await;
            state.bind_conversation(&self.conversation).await?;
        }
        // The native model selector changes the advertised thought levels.
        // Validate each level against the config options echoed after that
        // model write, never against only the session-open snapshot.
        for (config_id, value) in config_writes {
            if config_id == effort_option {
                let model_is_advertised = self
                    .advertised_models
                    .iter()
                    .any(|id| id == &self.current_base);
                if (model_is_advertised
                    || vendor().always_checked_efforts.contains(&value.as_str()))
                    && !self.advertised_levels.iter().any(|id| id == &value)
                {
                    return Err(Error::new(
                        ErrorCode::ProfileError,
                        format!(
                            "{} thought level is not advertised by the selected ACP model",
                            super::vendor::label()
                        ),
                    ));
                }
            }
            let options = self
                .write_config_option(&config_id, &value, deadline)
                .await?;
            self.refresh_advertised_options(&options).await;
            if config_id == "model" {
                self.current_base = current_option_value(&options, "model").ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        format!("{} model was not read back", super::vendor::label()),
                    )
                })?;
            }
            if config_id == effort_option || config_id == "model" {
                self.current_level = current_option_value(&options, effort_option);
            }
            if let Some(current) = current_option_value(&options, "model") {
                effective["model"] = json!(current);
            }
            if let Some(current) = current_option_value(&options, effort_option) {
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
                    format!(
                        "{} requested session mode is not advertised by the ACP session",
                        super::vendor::label()
                    ),
                ));
            }
            let options = self.write_config_option("mode", mode, deadline).await?;
            let current_mode = current_option_value(&options, "mode");
            if current_mode.as_deref() != Some(mode) {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!("{} session mode was not read back", super::vendor::label()),
                ));
            }
            if let Some(object) = effective.as_object_mut() {
                object.insert("mode".to_owned(), json!(current_mode));
                object.insert("mode_verified".to_owned(), Value::Bool(true));
            }
        }
        effective["model_verified"] = Value::Bool(true);
        let mut effective = with_model_catalogue_diagnostic(effective, catalogue_omits_model);
        if super::vendor::extensions().is_some() {
            effective["effort"] = json!(self.current_level);
            effective["effort_verified"] = json!(true);
        }
        if effective.get("context_points").is_none() {
            effective = with_context_points(
                effective,
                &[InjectPoint::NextInput, InjectPoint::TurnSafePoint],
            );
        }
        if *self.stream.borrow() != StreamState::Open {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "{} ACP stream is already incomplete",
                    super::vendor::label()
                ),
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
        plan: &dyn AcpPlan,
        peer: &PeerClient,
        hooks: Option<(Box<dyn OwnedNativeConfig>, HookServer)>,
        mcp_config: Option<Box<dyn OwnedNativeConfig>>,
        source: super::task::TaskSource,
    ) -> Result<Self> {
        let session = Self::spawn(
            agent_params,
            plan,
            peer,
            &params.task_credential,
            hooks,
            mcp_config,
        )
        .await?;
        session.state.lock().await.bind_task_source(source);
        Ok(session)
    }

    pub(crate) async fn bind_agent_journal(
        &mut self,
        journal: crate::peer::journal::Journal,
        daemon: watch::Receiver<Option<PeerClient>>,
    ) {
        self.state.lock().await.bind_agent_journal(journal, daemon);
    }

    pub(crate) async fn task_send(&mut self, op_id: &str, text: &str) -> Result<Value> {
        if self.state.lock().await.contains_secret(text) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                format!(
                    "{} Task input contains a Runtime credential",
                    super::vendor::label()
                ),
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
                        format!(
                            "{} Task turn has no terminal receipt",
                            super::vendor::label()
                        ),
                    )
                }));
            }
        }
        self.stop_operation(op_id.to_owned()).await
    }

    pub async fn command(&mut self, params: AgentCommandParams) -> Result<DispatchOutcome> {
        let result = match &params.verb {
            AgentCommandVerb::Send => self.send(params).await,
            AgentCommandVerb::Configure => self.configure(params).await,
            AgentCommandVerb::Steer => return self.begin_steer(params).await,
            AgentCommandVerb::Interrupt => self.interrupt(params).await,
            AgentCommandVerb::Approve | AgentCommandVerb::Deny | AgentCommandVerb::Answer => {
                self.reply_request(params).await
            }
            AgentCommandVerb::Compact
                if super::vendor::extensions().is_some()
                    && params.turn_id.is_none()
                    && params.request_id.is_none() =>
            {
                let command = vendor()
                    .compact_command
                    .ok_or_else(|| Error::new(ErrorCode::Unsupported, "No ACP compact command"))?;
                let (turn_id, receiver) = self
                    .dispatch_text(
                        &params.command_id,
                        command,
                        &[],
                        true,
                        Instant::now() + SEND_TIMEOUT,
                    )
                    .await?;
                return Ok(DispatchOutcome::Deferred(DeferredControl {
                    generation: self.generation,
                    verb: params.verb,
                    command_id: params.command_id,
                    turn_id,
                    receiver,
                }));
            }
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                format!("{} does not support this command", super::vendor::label()),
            )),
        };
        result.map(DispatchOutcome::Immediate)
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
                    format!(
                        "{} request reply needs its captured turn id",
                        super::vendor::label()
                    ),
                )
            })?;
        let request_id = params
            .request_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!(
                        "{} request reply needs its captured request id",
                        super::vendor::label()
                    ),
                )
            })?;
        // The event task owns no transport client: the native decision
        // travels on this call, serialized behind queued frames. A dead
        // native process latches unknown without attempting a write.
        if self.native.transport.process_exit_observed() {
            let mut state = self.state.lock().await;
            state.retain_unknown_reply(request_id, &params.command_id);
            return Ok(crate::session::unknown_control(&format!(
                "{} request reply destination is unavailable; it will not be repeated",
                super::vendor::label()
            )));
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
            Err(_) => crate::session::unknown_control(&format!(
                "{} request reply outcome is unknown",
                super::vendor::label()
            )),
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
                format!(
                    "{} ACP set_config_option response did not match its envelope",
                    super::vendor::label()
                ),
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
                format!(
                    "{} ACP config write was not echoed by the server",
                    super::vendor::label()
                ),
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
        self.refresh_advertised_options(&options).await;
        let effort_option = vendor().effort_option;
        if let Some(effort) = effort
            && current_option_value(&options, effort_option).as_deref() != Some(effort)
        {
            let selection =
                ModelSelection::new(model, self.advertised_models.iter().find(|id| *id == model));
            if !selection.allows_effort(|_| self.advertised_levels.iter().any(|id| id == effort)) {
                return false;
            }
            let Ok(echoed) = self
                .write_config_option(effort_option, effort, deadline)
                .await
            else {
                return false;
            };
            options = echoed;
            self.refresh_advertised_options(&options).await;
        }
        let restored = current_option_value(&options, "model").as_deref() == Some(model)
            && current_option_value(&options, effort_option).as_deref() == effort;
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
                format!(
                    "{} configure targets the session, without a turn or request target",
                    super::vendor::label()
                ),
            ));
        }
        if self.native.transport.process_exit_observed() {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "{} process exited; the configuration was not dispatched",
                    super::vendor::label()
                ),
            ));
        }
        if !self.ready_for_dispatch() {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("{} session readiness is unresolved", super::vendor::label()),
            ));
        }
        // Pre-write validation failures reject with proof of no effect
        // (the resolver is pure and nothing has been written yet), so the
        // settings lane stays free. Only an ambiguous outcome at or after
        // the first write is unknown.
        let effort_option = vendor().effort_option;
        let always_checked = vendor().always_checked_efforts;
        let target = match (vendor().resolve_configure_target)(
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
        if self
            .model_scope
            .as_ref()
            .is_some_and(|scope| !scope.contains(&target.base))
        {
            return Ok(
                json!({"state":"rejected","reason":"Model is outside the frozen provider catalogue"}),
            );
        }
        let old_base = self.current_base.clone();
        let old_level = self.current_level.clone();
        let catalogue_omits_model = !self.advertised_models.iter().any(|id| id == &target.base);
        let target_model_advertised = !catalogue_omits_model;
        if target.base == old_base
            && target.level.as_deref().is_some_and(|level| {
                (target_model_advertised || always_checked.contains(&level))
                    && !self.advertised_levels.iter().any(|id| id == level)
            })
        {
            return Ok(json!({
                "state": "rejected",
                "reason": format!("{} thought level is not advertised by the ACP session", super::vendor::label()),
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
                        "where": super::vendor::site("configure.set_model"),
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
                    "reason": format!("{} model write was not verified; the prior model and effort were restored", super::vendor::label()),
                    "model_verified": false,
                    "effort_verified": false,
                }));
            }
            Err(_) => {
                self.readiness = Readiness::ControlUnknown;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "{} configure could not verify restoration after its model write",
                        super::vendor::label()
                    ),
                ));
            }
        };
        self.refresh_advertised_options(&model_options).await;
        if current_option_value(&model_options, "model").as_deref() != Some(target.base.as_str()) {
            if self
                .restore_config_cohort(&old_base, old_level.as_deref())
                .await
            {
                return Ok(json!({
                    "state": "rejected",
                    "reason": format!("{} model write did not match its requested selector; the prior model and effort were restored", super::vendor::label()),
                    "model_verified": false,
                    "effort_verified": false,
                }));
            }
            self.readiness = Readiness::ControlUnknown;
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "{} configure could not verify restoration after its model readback",
                    super::vendor::label()
                ),
            ));
        }
        if target.level.as_deref().is_some_and(|level| {
            (always_checked.contains(&level)
                || self.advertised_models.iter().any(|id| id == &target.base))
                && !self.advertised_levels.iter().any(|id| id == level)
        }) {
            if self
                .restore_config_cohort(&old_base, old_level.as_deref())
                .await
            {
                return Ok(with_model_catalogue_diagnostic(
                    json!({
                        "state": "rejected",
                        "reason": format!("{} thought level is not advertised for the selected ACP model; the prior model and effort were restored", super::vendor::label()),
                        "model_verified": false,
                        "effort_verified": false,
                    }),
                    catalogue_omits_model,
                ));
            }
            self.readiness = Readiness::ControlUnknown;
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "{} configure could not verify restoration after thought-level preflight",
                    super::vendor::label()
                ),
            ));
        }
        if let Some(level) = target.level.as_deref() {
            let options = match self
                .write_config_option(effort_option, level, deadline)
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
                                .then_some(super::vendor::site("configure.set_thought_level")),
                            "model_verified": false,
                            "effort_verified": false,
                        }),
                        catalogue_omits_model,
                    ));
                }
                Err(_) => {
                    self.readiness = Readiness::ControlUnknown;
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        format!(
                            "{} configure could not verify restoration after its thought-level write",
                            super::vendor::label()
                        ),
                    ));
                }
            };
            self.refresh_advertised_options(&options).await;
            if current_option_value(&options, "model").as_deref() != Some(target.base.as_str())
                || current_option_value(&options, effort_option).as_deref() != Some(level)
            {
                if self
                    .restore_config_cohort(&old_base, old_level.as_deref())
                    .await
                {
                    return Ok(with_model_catalogue_diagnostic(
                        json!({
                            "state": "rejected",
                            "reason": format!("{} did not read back the requested model and effort together; the prior model and effort were restored", super::vendor::label()),
                            "model_verified": false,
                            "effort_verified": false,
                        }),
                        catalogue_omits_model,
                    ));
                }
                self.readiness = Readiness::ControlUnknown;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "{} configure could not verify restoration after cohort readback",
                        super::vendor::label()
                    ),
                ));
            }
        }
        self.current_base = target.base;
        self.current_level = if target.level.is_some() {
            target.level.clone()
        } else {
            current_option_value(&model_options, effort_option)
        };
        self.state
            .lock()
            .await
            .observe_quota_model(&self.current_base);
        let effective_model = if target.level.is_some() {
            target.effective_model
        } else {
            match self.current_level.as_deref() {
                Some(level) if vendor().effort_in_model_name => {
                    format!("{}-{level}", self.current_base)
                }
                _ => self.current_base.clone(),
            }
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
                format!(
                    "{} send accepts only args.text, without a turn or request target",
                    super::vendor::label()
                ),
            ));
        }
        let text = params.input_text().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{} send requires args.text", super::vendor::label()),
            )
        })?;
        self.send_text(&params.command_id, text, &params.context)
            .await
    }

    async fn send_text(
        &mut self,
        op_id: &str,
        text: &str,
        context: &[eliot_core::ContextItem],
    ) -> Result<Value> {
        let deadline = Instant::now() + SEND_TIMEOUT;
        let (_, association) = self
            .dispatch_text(op_id, text, context, false, deadline)
            .await?;
        wait_for_association(association, deadline).await
    }

    async fn dispatch_text(
        &mut self,
        op_id: &str,
        text: &str,
        context: &[eliot_core::ContextItem],
        wait_for_compaction: bool,
        deadline: Instant,
    ) -> Result<(String, oneshot::Receiver<Result<Value>>)> {
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                format!("{} input exceeds the text bound", super::vendor::label()),
            ));
        }
        if op_id == self.start_command && !self.state.lock().await.is_task()
            || self.stop.as_deref() == Some(op_id)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!(
                    "{} command id belongs to another operation",
                    super::vendor::label()
                ),
            ));
        }
        if self.native.transport.process_exit_observed() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!(
                    "{} process exited; new input was not dispatched",
                    super::vendor::label()
                ),
            )
            .with_where(super::vendor::site("send.prepare")));
        }
        if !self.ready_for_dispatch() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!("{} session readiness is unresolved", super::vendor::label()),
            )
            .with_where(super::vendor::site("send.prepare")));
        }
        let manual_compaction_requested = vendor()
            .compact_command
            .is_some_and(|command| text.split_whitespace().next() == Some(command));
        let combined = with_claimed_context(text, context, super::vendor::label())
            .map_err(send_preparation_error)?;
        let turn = format!(
            "{}-{}",
            super::vendor::vendor().id_prefix,
            ulid::Ulid::generate()
        );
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
                    format!("{} input preparation timed out", super::vendor::label()),
                )
                .with_where(super::vendor::site("send.prepare"))
            })?;
            let opened_at = process_birth_boundary().map_err(send_preparation_error)?;
            // A newly launched native hook helper must be strictly newer even
            // when the OS exposes process births in coarse clock ticks.
            if vendor().hooks.is_some() {
                await_newer_hook_tick(
                    opened_at,
                    (Instant::now() + Duration::from_millis(100)).min(deadline),
                )
                .await
                .map_err(send_preparation_error)?;
            }
            let association = state.prepare(
                op_id.to_owned(),
                turn.clone(),
                manual_compaction_requested,
                wait_for_compaction,
                opened_at,
            )?;
            state.attach_context(op_id, context.to_vec())?;
            // Transfer the fence before I/O. A slow event commit must not
            // hold the send RPC open or drop a still-live native call.
            state.arm_fenced(registration, &turn);
            association
        };
        let unknown = Err(Error::new(
            ErrorCode::Unknown,
            format!(
                "{} input may have applied and will not be resent",
                super::vendor::label()
            ),
        ));
        // Native write acceptance is transport delivery only. The event
        // owner acknowledges after committing correlated native evidence.
        let dispatched = self.client.dispatch_fenced_write(write, deadline).await;
        match dispatched {
            Ok(_) => Ok((turn, association)),
            Err(error) if native_no_write(error.code.as_str()) => {
                match timeout_at(deadline, self.state.lock()).await {
                    Ok(mut state) => match state.withdraw_unwritten(op_id) {
                        Ok(()) => Err(error.with_where(super::vendor::site("send.dispatch"))),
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

    async fn begin_steer(&mut self, params: AgentCommandParams) -> Result<DispatchOutcome> {
        if vendor().hooks.is_none() && !(self.steering && super::vendor::extensions().is_some()) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("{} does not support steer", vendor().label),
            ));
        }
        if params.request_id.is_some() || params.args.as_object().is_none_or(|args| args.len() != 1)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!(
                    "{} steer accepts only args.text and an exact turn",
                    super::vendor::label()
                ),
            ));
        }
        let turn_id = params
            .turn_id
            .as_deref()
            .filter(|turn| !turn.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!("{} steer requires a captured turn", super::vendor::label()),
                )
            })?;
        let text = params.input_text().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{} steer requires args.text", super::vendor::label()),
            )
        })?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                format!("{} steer exceeds the text bound", super::vendor::label()),
            ));
        }
        if text.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("{} steer text is empty", super::vendor::label()),
            ));
        }
        if self.state.lock().await.contains_secret(text) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                format!(
                    "{} steer contains a known credential",
                    super::vendor::label()
                ),
            ));
        }
        if params.command_id == self.start_command || self.stop.as_ref() == Some(&params.command_id)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!(
                    "{} command id belongs to another operation",
                    super::vendor::label()
                ),
            ));
        }
        if !self.ready_for_dispatch() || self.native.transport.process_exit_observed() {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "{} steer session readiness is unresolved",
                    super::vendor::label()
                ),
            ));
        }
        if self.steer_inflight.is_some() {
            return Err(Error::new(
                ErrorCode::Busy,
                format!(
                    "{} already has a steer awaiting its native receipt",
                    super::vendor::label()
                ),
            ));
        }

        if let Some(ext) = super::vendor::extensions() {
            {
                let state = self.state.lock().await;
                if state.source_unknown
                    || state.batch_unknown
                    || state.active_turn() != Some(turn_id)
                {
                    return Err(Error::new(
                        ErrorCode::NativeNotDispatched,
                        "Steer requires the exact active turn",
                    ));
                }
            }
            let (reply, rx) = oneshot::channel();
            let deadline = Instant::now() + TIMEOUT;
            let request = self.client.prepare_fenced(
                ext.steer,
                prompt_params(&self.conversation, text),
                FencedKind::Steer(turn_id.into(), reply),
            )?;
            let outcome = match self.client.dispatch_fenced(request, deadline).await {
                Ok((_, _guard)) => timeout_at(deadline, rx)
                    .await
                    .ok()
                    .and_then(|received| received.ok())
                    .flatten(),
                Err(e) if native_no_write(e.code.as_str()) => return Err(e),
                Err(_) => None,
            };
            let state = match outcome {
                Some(true) => "applied",
                Some(false) => "rejected",
                None => {
                    // OpenCode can leave an input queued if the turn ended during
                    // admission. Never send another prompt into this process.
                    self.readiness = Readiness::ControlUnknown;
                    return Ok(DispatchOutcome::Immediate(json!({
                        "state":"unknown","turn_id":turn_id,"command_id":params.command_id,
                        "mechanism":ext.steer,"reason":"ACP steer delivery unconfirmed"
                    })));
                }
            };
            return Ok(DispatchOutcome::Immediate(
                json!({"state":state,"command_id":params.command_id,"turn_id":turn_id}),
            ));
        }
        let output = HookOutput::with_system_message(text.to_owned());
        if serde_json::to_vec(&output).map_or(true, |bytes| {
            bytes.len().saturating_add(1) > MAX_FRAME_BYTES
        }) {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                format!(
                    "{} steer does not fit one PreInvocation response",
                    super::vendor::label()
                ),
            ));
        }
        let receiver = self.state.lock().await.arm_steer(
            params.command_id.clone(),
            turn_id.to_owned(),
            text.to_owned(),
        )?;
        self.steer_inflight = Some(0);
        Ok(DispatchOutcome::Deferred(DeferredControl {
            generation: self.generation,
            verb: params.verb,
            command_id: params.command_id,
            turn_id: turn_id.to_owned(),
            receiver,
        }))
    }

    pub fn settle_control(
        &mut self,
        generation: i64,
        verb: AgentCommandVerb,
        outcome: Result<Value>,
    ) -> Result<Value> {
        if generation != self.generation {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!(
                    "{} deferred control receipt crossed generations",
                    super::vendor::label()
                ),
            ));
        }
        if verb == AgentCommandVerb::Compact {
            return outcome;
        }
        if self.steer_inflight.is_none() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!("{} steer receipt is not live", super::vendor::label()),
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
                format!(
                    "{} interrupt accepts no request target or args",
                    super::vendor::label()
                ),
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
                    format!("{} interrupt preparation timed out", super::vendor::label()),
                )
            })?;
            if state.stopped || self.native.transport.process_exit_observed() {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!("{} native session is closed", super::vendor::label()),
                ));
            }
            let Some(turn_id) = bound_turn else {
                return crate::session::idle_interrupt_result(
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
        if op_id == self.start_command || self.stop.as_deref() == Some(op_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!(
                    "{} command id belongs to another operation",
                    super::vendor::label()
                ),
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
                format!("{} interrupt dispatch timed out", super::vendor::label()),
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
                let mut outcome = interrupt_settlement_outcome(
                    super::vendor::label(),
                    op_id,
                    turn_id,
                    cancelled,
                )?;
                if owner_control {
                    outcome["interrupt_confirmed"] = json!(cancelled == Some(true));
                }
                Ok(outcome)
            }
            Err(error) if error.code == ErrorCode::NativeNotDispatched => Err(error),
            Err(error) if native_no_write(error.code.as_str()) => Ok(
                json!({"state": "rejected", "reason": format!("{} interrupt was not dispatched", super::vendor::label())}),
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
        let stop = self.stop.as_ref() == Some(&params.command_id);
        let session_selector = params.command_id == self.start_command;
        let live_turn = state
            .live_turn_for_command(&params.command_id)
            .or_else(|| state.latest_terminal_turn_for_command(&params.command_id));
        if !session_selector && !stop && live_turn.is_none() {
            return unknown_snapshot(
                &params,
                &format!("{} command identity is not live", super::vendor::label()),
            );
        }
        let turn = params.turn_id.as_deref().or(live_turn);
        if let (Some(requested), Some(bound)) = (params.turn_id.as_deref(), live_turn)
            && requested != bound
        {
            return unknown_snapshot(
                &params,
                &format!(
                    "{} snapshot turn binding is not live",
                    super::vendor::label()
                ),
            );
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
                format!(
                    "{} turn snapshot could not be encoded",
                    super::vendor::label()
                ),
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
                process_exited
                    && self
                        .event_task
                        .as_ref()
                        .is_ok_and(|task| task.as_ref().is_none_or(JoinHandle::is_finished)),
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
        if command_id == self.start_command {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!(
                    "{} command id belongs to another operation",
                    super::vendor::label()
                ),
            ));
        }
        if !begin_stop(
            &mut self.stop,
            self.readiness == Readiness::Stopped,
            &command_id,
            super::vendor::label(),
        )? {
            {
                let mut state = self.state.lock().await;
                state.stopping = true;
                state
                    .close_pending_requests(None)
                    .await
                    .map_err(|error| self.client.diagnostic_error(error))?;
            }
            self.terminate(false).await?;
            self.readiness = Readiness::Stopped;
        }
        Ok(json!({"state": "applied"}))
    }

    pub async fn wait_for_native_exit(&mut self) {
        crate::native_lifecycle::wait_for_native_exit(Some(&mut self.native.transport)).await;
    }

    /// Native EOF already settles fenced prompt/load and hook waiters. Drain
    /// that task before retiring; `ended` is reserved for actual native End.
    pub async fn retire_native_exit(&mut self) -> Result<()> {
        release_exited_config(
            self.native.transport.process_exit_observed(),
            &mut self.hook_config,
            &mut self.mcp_config,
        );
        let drained = crate::native_lifecycle::drain_native_exit(
            &mut self.native.transport,
            drain_events(&mut self.event_task),
        )
        .await;
        if let Ok(task) = &mut self.event_task
            && let Some(task) = task.take()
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
        if self.readiness == Readiness::Stopped {
            return Ok(());
        }
        if self.readiness == Readiness::ControlUnknown {
            self.readiness = Readiness::Unavailable;
        }
        let ready = self.ready_for_dispatch();
        let deadline = Instant::now() + TIMEOUT;
        let begin = async {
            {
                let mut state = self.state.lock().await;
                state.stopping = true;
                state.cancel_pending_steer();
            }
            if ready && !self.conversation.is_empty() {
                let _ = self
                    .client
                    .call(
                        "session/close",
                        json!({"sessionId": self.conversation}),
                        Instant::now() + CLOSE_TIMEOUT,
                    )
                    .await;
            }
            Ok(())
        };
        let native = async {
            // Only forced cleanup may kill. Agent and Task stop wait for ACP EOF.
            let exit = if force {
                self.native.transport.terminate(true, deadline).await
            } else {
                self.native.close_gracefully(deadline).await
            };
            let observed = self.native.transport.process_exit_observed();
            release_exited_config(observed, &mut self.hook_config, &mut self.mcp_config);
            let output = if force {
                // NativeChild::terminate includes output drain in its result.
                Ok(())
            } else if observed {
                self.native.drain_output(deadline).await
            } else {
                Err(Error::new(
                    ErrorCode::Unknown,
                    format!("{} exit is unconfirmed", super::vendor::label()),
                ))
            };
            (exit, output)
        };
        stop_owned_session(
            super::vendor::label(),
            Some((deadline, deadline)),
            begin,
            native,
            drain_events(&mut self.event_task),
        )
        .await
        .map_err(|error| self.client.diagnostic_error(error))?;
        // Never emit session.ended on an unconfirmed process exit or drain.
        if ready {
            self.state.lock().await.ended().await?;
        }
        self.readiness = Readiness::Unavailable;
        Ok(())
    }
}

async fn drain_events(task: &mut Result<Option<JoinHandle<()>>>) -> Result<()> {
    // Timeout leaves the same reader available. A failed join must also
    // survive later cleanup, which cannot poll a consumed handle again.
    if let Ok(Some(reader)) = task {
        *task = reader.await.map(|()| None).map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                format!("{} native event task failed", super::vendor::label()),
            )
        });
    }
    task.as_ref().map(|_| ()).map_err(Clone::clone)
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
            Self::NativeTerminal => "native Stop hook behind session/list",
            Self::NativeRunning => "native PreInvocation run open",
            Self::NativeUnknown => "native cancel without native terminal",
            Self::NativeReadback => "native Stop readback after unknown",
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
        "mechanism": events::steer_mechanism(),
        "native_hook": "PreInvocation",
        "reason": reason,
    })
}

fn release_exited_config(
    process_exit_observed: bool,
    hooks: &mut Option<Box<dyn OwnedNativeConfig>>,
    mcp: &mut Option<Box<dyn OwnedNativeConfig>>,
) {
    if process_exit_observed {
        for config in [hooks.take(), mcp.take()].into_iter().flatten() {
            config.release(true);
        }
    }
}

#[cfg(all(test, unix))]
mod retained_start_identity_tests {
    use super::*;
    use crate::{Peer, native_stdio::NativeLaunch};
    use eliot_core::SecretPolicy;

    fn unsupported<T>() -> Result<T> {
        Err(Error::new(ErrorCode::Unsupported, "fixture"))
    }

    static FIXTURE: super::super::vendor::AcpVendor = super::super::vendor::AcpVendor {
        harness: "fixture",
        label: "Fixture",
        client_name: "eliot-fixture",
        labels: crate::native_transport::NativeLabels {
            short: "Fixture",
            server: "Fixture ACP server",
        },
        id_prefix: "fixture",
        effort_option: "thought_level",
        always_checked_efforts: &[],
        effort_in_model_name: false,
        compact_command: None,
        file_edit_tools: &[],
        background_open_tools: false,
        text_quota_hint: None,
        runtime_quota: None,
        owner_rules_meta: |_, _| Ok(None),
        plan: |_| unsupported(),
        resolve_configure_target: |_, _, _| unsupported(),
        model_list: |_| Box::pin(async { unsupported() }),
        native_delete: |_, _| Box::pin(async { unsupported() }),
        quota_read: None,
        hooks: None,
    };

    #[tokio::test]
    async fn configure_unknown_keeps_only_the_exact_live_agent_start_identity() {
        super::super::vendor::install(&FIXTURE).unwrap();
        let child = AcpProcess::spawn(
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
            event_task: Ok(None),
            hooks: None,
            hook_config: None,
            mcp_config: None,
            readiness: Readiness::Unavailable,
            steer_inflight: None,
            steering: false,
            stop: None,
            advertised_models: vec![],
            model_scope: None,
            advertised_levels: vec![],
            current_base: "fixture-model".into(),
            current_level: None,
        };

        let exact = Some(("fixture-scope", "fixture-session"));
        assert_eq!(session.runtime_agent_start_identity("fixture-start"), None);
        session.readiness = Readiness::Ready;
        assert_eq!(session.runtime_start_identity("fixture-start"), exact);
        session.readiness = Readiness::ControlUnknown;
        assert_eq!(session.runtime_agent_start_identity("fixture-start"), exact);
        assert_eq!(session.runtime_agent_start_identity("other-start"), None);
        assert_eq!(session.runtime_start_identity("fixture-start"), None);
        assert!(!session.ready_for_dispatch());
        session.stop = Some("fixture-stop".into());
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

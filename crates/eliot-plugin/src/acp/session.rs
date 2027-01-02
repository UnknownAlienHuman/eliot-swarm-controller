use agent_client_protocol_schema::{
    CancelNotification, ClientCapabilities, CloseSessionRequest, ElicitationCapabilities,
    ElicitationFormCapabilities, Implementation, InitializeRequest, LoadSessionRequest, McpServer,
    NewSessionRequest, ProtocolVersion, ResumeSessionRequest, SetSessionConfigOptionRequest,
};
use eliot_core::ErrorCode;
use std::{sync::Arc, time::Duration};

use crate::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    MAX_FRAME_BYTES, MAX_TEXT_BYTES, PeerClient,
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

use super::vendor::settings;
use super::{
    events::{self, Shared},
    hooks::{self, HookOutput, HookServer},
    host::TIMEOUT,
    native::{
        AcpChannel, AcpProcess, ConfigOption, FencedKind, InitializeResult, LoadSessionResult,
        SessionResult, SetConfigOptionResult, StreamState, prompt_params,
    },
    vendor::{AcpPlan, CANCEL_TURN_REFUSAL, OwnedNativeConfig, extensions, site, vendor},
};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
const SEND_TIMEOUT: Duration = Duration::from_secs(25);
const INTERRUPT_TIMEOUT: Duration = Duration::from_secs(8);

fn labeled(message: impl Into<String>) -> String {
    format!("{} {}", vendor().label, message.into())
}

use super::vendor::error as fail;

pub(crate) async fn await_newer_hook_tick(opened_at: u64, until: Instant) -> Result<()> {
    while process_birth_boundary()? <= opened_at {
        let now = Instant::now();
        if now >= until {
            return Err(fail(
                ErrorCode::Timeout,
                "could not establish a new hook birth tick",
            ));
        }
        crate::retry::wait_until(Some((now + Duration::from_millis(2)).min(until))).await;
    }
    Ok(())
}

fn admit_cancel(state: &events::State, turn_id: &str, owner_control: bool) -> Result<()> {
    if !owner_control && (state.source_unknown || state.batch_unknown) {
        return Err(fail(
            ErrorCode::Unknown,
            "cannot confirm the cancel target while source or batch evidence is unresolved",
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
            "message": labeled("rejected the prompt before admission"),
            "where": error.failure_where,
            "origin": "harness",
        })),
        _ => Err(fail(
            ErrorCode::Unknown,
            "input association is unconfirmed; input will not be resent",
        )),
    }
}

fn send_preparation_error(error: Error) -> Error {
    error
        .with_code(ErrorCode::NativeNotDispatched)
        .with_where(site("send.prepare"))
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

fn advertised_option_values(options: &[ConfigOption], id: &str) -> Vec<String> {
    options
        .iter()
        .find(|option| option.id == id)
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
    advertised_models: Vec<String>,
    model_scope: Option<Vec<String>>,
    steering: bool,
    image_prompts: bool,
    advertised_levels: Vec<String>,
    current_base: String,
    current_level: Option<String>,
}

impl Drop for Session {
    fn drop(&mut self) {
        let exited = self.native.transport.process_exit_observed();
        for config in [self.hook_config.take(), self.mcp_config.take()]
            .into_iter()
            .flatten()
        {
            config.release(exited);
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
        if let Some(ext) = extensions() {
            self.state.lock().await.catalogue = (ext.catalogue)(options);
        }
        self.advertised_models = advertised_option_values(options, "model");
        self.advertised_levels =
            advertised_option_values(options, settings().effort_option.as_str());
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
                    return Err(fail(
                        ErrorCode::Invalid,
                        "hook environment names are reserved for this generation",
                    ));
                }
                if hook_config.root() != plan.hook_discovery() {
                    return Err(fail(
                        ErrorCode::Invalid,
                        "hook discovery root changed after staging",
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
            params,
            plan.policy().clone(),
            plan.launch().cwd.to_string_lossy().into_owned(),
        );
        state.bind_runtime_quota(plan.launch());
        let state = Arc::new(Mutex::new(state));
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
            image_prompts: false,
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
                vendor().label,
                "ACP",
                "conversation",
                TIMEOUT.min(start_deadline.saturating_duration_since(Instant::now())),
            )
            .await?;
        }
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
        let capabilities = ClientCapabilities::new().elicitation(Some(
            ElicitationCapabilities::new().form(ElicitationFormCapabilities::new()),
        ));
        let init_value = self
            .client
            .call(
                "initialize",
                json!(
                    InitializeRequest::new(ProtocolVersion::V1)
                        .client_capabilities(capabilities)
                        .client_info(Implementation::new(
                            vendor().client_name,
                            env!("CARGO_PKG_VERSION")
                        ))
                ),
                deadline,
            )
            .await?;
        self.steering = settings()
            .steer_mechanism
            .as_ref()
            .is_some_and(|s| (s.supported)(&init_value));
        let init: InitializeResult = serde_json::from_value(init_value).map_err(|_| {
            fail(
                ErrorCode::Unknown,
                "ACP initialize response did not match its envelope",
            )
        })?;
        if init.protocol_version != 1 {
            return Err(fail(ErrorCode::Unsupported, "did not negotiate ACP v1"));
        }
        self.image_prompts = init.agent_capabilities["promptCapabilities"]["image"] == true;
        let owner_rules_meta = (vendor().owner_rules_meta)(&init, owner_rules)?;
        if (task || plan.resume().is_some()) && !init.supports_load() && !init.supports_resume() {
            return Err(fail(
                ErrorCode::Unsupported,
                "ACP agent does not advertise session load or resume",
            ));
        }
        let mcp_servers: Vec<McpServer> = plan
            .mcp()
            .map(|mcp| mcp.entry())
            .transpose()?
            .into_iter()
            .collect();
        let meta = owner_rules_meta
            .map(|value| {
                serde_json::from_value::<serde_json::Map<String, Value>>(value)
                    .map_err(|_| fail(ErrorCode::Invalid, "owner rules metadata is not an object"))
            })
            .transpose()?;
        let session = if let Some(resume) = plan.resume() {
            let resume_method = if init.supports_resume() {
                "session/resume"
            } else {
                "session/load"
            };
            let resume_params = if init.supports_resume() {
                json!(
                    ResumeSessionRequest::new(resume.to_owned(), plan.launch().cwd.clone())
                        .mcp_servers(mcp_servers)
                        .meta(meta.clone())
                )
            } else {
                json!(
                    LoadSessionRequest::new(resume.to_owned(), plan.launch().cwd.clone())
                        .mcp_servers(mcp_servers)
                        .meta(meta.clone())
                )
            };
            let (reply, rx) = oneshot::channel();
            let (write, _guard) =
                self.client
                    .prepare_fenced(resume_method, resume_params, FencedKind::Load)?;
            {
                let mut state = self.state.lock().await;
                state.bind_conversation(resume).await?;
                state.loading = Some(reply);
            }
            self.client.dispatch_fenced_write(write, deadline).await?;
            let loaded = timeout_at(deadline, rx)
                .await
                .map_err(|_| fail(ErrorCode::Unknown, "ACP load reply deadline elapsed"))?
                .map_err(|_| fail(ErrorCode::Unknown, "ACP load outcome is unknown"))??;
            let loaded: LoadSessionResult = serde_json::from_value(loaded).map_err(|_| {
                fail(
                    ErrorCode::Unknown,
                    "ACP session restore response did not match its envelope",
                )
            })?;
            if loaded
                .session_id
                .as_deref()
                .is_some_and(|session_id| session_id != resume)
            {
                return Err(fail(
                    ErrorCode::SourceIntegrity,
                    "ACP session restore returned a different conversation",
                ));
            }
            SessionResult {
                session_id: resume.to_owned(),
                modes: loaded.modes,
                config_options: loaded.config_options,
            }
        } else {
            let created = self
                .client
                .call(
                    "session/new",
                    json!(
                        NewSessionRequest::new(plan.launch().cwd.clone())
                            .mcp_servers(mcp_servers)
                            .meta(meta)
                    ),
                    deadline,
                )
                .await?;
            serde_json::from_value(created).map_err(|_| {
                fail(
                    ErrorCode::Unknown,
                    "ACP session response did not match its envelope",
                )
            })?
        };
        if let Some(config) = self.mcp_config.as_mut() {
            config.session_opened();
        }
        plan.verify_mcp(start_deadline).await?;
        let deadline = (Instant::now() + TIMEOUT).min(start_deadline);
        let mut effective = plan.check_session(&init, &session)?;
        self.current_base = effective
            .get("model")
            .and_then(Value::as_str)
            .filter(|model| !model.is_empty())
            .ok_or_else(|| fail(ErrorCode::Unknown, "effective model was not read back"))?
            .to_owned();
        self.current_level = effective
            .get("thought_level")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let effort_option = settings().effort_option.as_str();
        self.refresh_advertised_options(session.config_options.as_deref().unwrap_or_default())
            .await;
        let config_writes = plan.config_writes();
        let catalogue_omits_model = config_writes
            .iter()
            .any(|(key, value)| key == "model" && !self.advertised_models.contains(value));
        self.conversation = session.session_id.clone();
        self.state
            .lock()
            .await
            .bind_conversation(&self.conversation)
            .await?;
        for (config_id, value) in config_writes {
            if config_id == effort_option
                && self.unsupported_effort(&self.current_base, Some(&value))
            {
                return Err(fail(
                    ErrorCode::ProfileError,
                    "thought level is not advertised by the selected ACP model",
                ));
            }
            let options = self
                .write_config_option(&config_id, &value, deadline)
                .await?;
            self.refresh_advertised_options(&options).await;
            if config_id == "model" {
                self.current_base = current_option_value(&options, "model")
                    .ok_or_else(|| fail(ErrorCode::Unknown, "model was not read back"))?;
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
        if let Some(mode) = plan.mode() {
            let advertised = session
                .selector("mode", "mode", "select")?
                .is_some_and(|o| o.option_values().iter().any(|(id, _)| id == mode));
            if !advertised {
                return Err(fail(
                    ErrorCode::Unsupported,
                    "requested session mode is not advertised by the ACP session",
                ));
            }
            let options = self.write_config_option("mode", mode, deadline).await?;
            effective["mode"] = json!(current_option_value(&options, "mode"));
        }
        effective["model_verified"] = Value::Bool(true);
        let mut effective = with_model_catalogue_diagnostic(effective, catalogue_omits_model);
        if extensions().is_some() {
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
            return Err(fail(ErrorCode::Unknown, "ACP stream is already incomplete"));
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
            return Err(fail(
                ErrorCode::SecretInPayload,
                "Task input contains a Runtime credential",
            ));
        }
        let deadline = Instant::now() + SEND_TIMEOUT;
        let (reply, association) = oneshot::channel();
        self.dispatch_text(op_id, text, &[], false, Some(reply), deadline)
            .await?;
        wait_for_association(association, deadline).await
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
                    fail(ErrorCode::Unknown, "Task turn has no terminal receipt")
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
                if extensions().is_some()
                    && params.turn_id.is_none()
                    && params.request_id.is_none() =>
            {
                let command = settings()
                    .compact_command
                    .as_deref()
                    .ok_or_else(|| Error::new(ErrorCode::Unsupported, "No ACP compact command"))?;
                let (reply, receiver) = oneshot::channel();
                let turn_id = self
                    .dispatch_text(
                        &params.command_id,
                        command,
                        &[],
                        true,
                        Some(reply),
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
            _ => Err(fail(
                ErrorCode::Unsupported,
                "does not support this command",
            )),
        };
        result.map(DispatchOutcome::Immediate)
    }

    async fn reply_request(&mut self, params: AgentCommandParams) -> Result<Value> {
        let turn_id = params
            .turn_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                fail(
                    ErrorCode::NativeNotDispatched,
                    "request reply needs its captured turn id",
                )
            })?;
        let request_id = params
            .request_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                fail(
                    ErrorCode::NativeNotDispatched,
                    "request reply needs its captured request id",
                )
            })?;
        if self.native.transport.process_exit_observed() {
            let mut state = self.state.lock().await;
            state.retain_unknown_reply(request_id, &params.command_id);
            return Ok(crate::session::unknown_control(&labeled(
                "request reply destination is unavailable; it will not be repeated",
            )));
        }
        Ok(self
            .state
            .lock()
            .await
            .reply_request(
                &params.command_id,
                request_id,
                turn_id,
                params.verb.as_str(),
                &params.args,
                &self.client,
            )
            .await
            .unwrap_or_else(|_| {
                crate::session::unknown_control("ACP request reply outcome is unknown")
            }))
    }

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
                json!(SetSessionConfigOptionRequest::new(
                    self.conversation.clone(),
                    config_id.to_owned(),
                    value.to_owned()
                )),
                deadline,
            )
            .await?;
        let echoed: SetConfigOptionResult = serde_json::from_value(echoed).map_err(|_| {
            fail(
                ErrorCode::Unknown,
                "ACP set_config_option response did not match its envelope",
            )
        })?;
        let verified = echoed
            .config_options
            .iter()
            .find(|option| option.id == config_id)
            .and_then(|option| option.current_value_str())
            .is_some_and(|current| current == value);
        if !verified {
            return Err(fail(
                ErrorCode::Unknown,
                "ACP config write was not echoed by the server",
            ));
        }
        Ok(echoed.config_options)
    }

    async fn restore_config_cohort(&mut self, model: &str, effort: Option<&str>) -> bool {
        let deadline = Instant::now() + TIMEOUT;
        let Ok(mut options) = self.write_config_option("model", model, deadline).await else {
            return false;
        };
        self.refresh_advertised_options(&options).await;
        let effort_option = settings().effort_option.as_str();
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

    fn unsupported_effort(&self, model: &String, level: Option<&String>) -> bool {
        level.is_some_and(|level| {
            (self.advertised_models.contains(model)
                || settings().always_checked_efforts.contains(level))
                && !self.advertised_levels.contains(level)
        })
    }

    pub async fn configure(&mut self, params: AgentCommandParams) -> Result<Value> {
        if params.turn_id.is_some() || params.request_id.is_some() {
            return Err(fail(
                ErrorCode::Invalid,
                "configure targets the session, without a turn or request target",
            ));
        }
        if self.native.transport.process_exit_observed() {
            return Err(fail(
                ErrorCode::Unknown,
                "process exited; the configuration was not dispatched",
            ));
        }
        if !self.ready_for_dispatch() {
            return Err(fail(ErrorCode::Unknown, "session readiness is unresolved"));
        }
        let effort_option = settings().effort_option.as_str();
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
        let catalogue_omits_model = !self.advertised_models.contains(&target.base);
        if target.base == self.current_base
            && self.unsupported_effort(&target.base, target.level.as_ref())
        {
            return Ok(
                json!({"state":"rejected","reason":labeled("thought level is not advertised by the ACP session")}),
            );
        }
        let deadline = Instant::now() + TIMEOUT;
        let mut setting = "model";
        let write = async {
            let options = self
                .write_config_option("model", &target.base, deadline)
                .await?;
            self.refresh_advertised_options(&options).await;
            let Some(level) = &target.level else {
                return Ok(options);
            };
            setting = "thought_level";
            if self.unsupported_effort(&target.base, Some(level)) {
                return Err(fail(
                    ErrorCode::Invalid,
                    "thought level is not advertised for the selected ACP model",
                ));
            }
            let options = self
                .write_config_option(effort_option, level, deadline)
                .await?;
            self.refresh_advertised_options(&options).await;
            if current_option_value(&options, "model").as_ref() != Some(&target.base) {
                return Err(fail(
                    ErrorCode::Unknown,
                    "model changed while setting effort",
                ));
            }
            Ok(options)
        }
        .await;
        let model_options = match write {
            Ok(options) => options,
            Err(error) => {
                let rejected = error.code == ErrorCode::NativeRejected;
                let mut data = json!({"state":"rejected","reason":error.message});
                if rejected {
                    data["origin"] = json!(FailureOrigin::Harness);
                    data["origin_evidence"] =
                        json!(format!("ACP {setting} setter returned a native error"));
                    data["where"] = json!(site(&format!("configure.set_{setting}")));
                }
                if !rejected || setting != "model" {
                    let base = self.current_base.clone();
                    let level = self.current_level.clone();
                    if !self.restore_config_cohort(&base, level.as_deref()).await {
                        self.readiness = Readiness::ControlUnknown;
                        return Err(fail(
                            ErrorCode::Unknown,
                            "configure could not verify restoration of model and effort",
                        ));
                    }
                    data["model_verified"] = json!(false);
                    data["effort_verified"] = json!(false);
                }
                return Ok(with_model_catalogue_diagnostic(data, catalogue_omits_model));
            }
        };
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
            return Err(fail(
                ErrorCode::Invalid,
                "send accepts only args.text, without a turn or request target",
            ));
        }
        let text = params
            .input_text()
            .ok_or_else(|| fail(ErrorCode::Invalid, "send requires args.text"))?;
        let turn = self
            .dispatch_text(
                &params.command_id,
                text,
                &params.context,
                false,
                None,
                Instant::now() + SEND_TIMEOUT,
            )
            .await?;
        // ACP v1 may be silent until the terminal response. Only turn.started
        // applies the SEND in Store, not the write or the first-token deadline.
        Ok(json!({"state": "queued", "turn_id": turn}))
    }

    async fn dispatch_text(
        &mut self,
        op_id: &str,
        text: &str,
        context: &[eliot_core::ContextItem],
        wait_for_compaction: bool,
        reply: Option<oneshot::Sender<Result<Value>>>,
        deadline: Instant,
    ) -> Result<String> {
        if text.len() > MAX_TEXT_BYTES {
            return Err(fail(
                ErrorCode::FrameTooLarge,
                "input exceeds the text bound",
            ));
        }
        if op_id == self.start_command && !self.state.lock().await.is_task()
            || self.stop.as_deref() == Some(op_id)
        {
            return Err(fail(
                ErrorCode::SourceIntegrity,
                "command id belongs to another operation",
            ));
        }
        if self.native.transport.process_exit_observed() {
            return Err(fail(
                ErrorCode::NativeNotDispatched,
                "process exited; new input was not dispatched",
            )
            .with_where(site("send.prepare")));
        }
        if !self.ready_for_dispatch() {
            return Err(fail(
                ErrorCode::NativeNotDispatched,
                "session readiness is unresolved",
            )
            .with_where(site("send.prepare")));
        }
        let manual_compaction_requested = settings()
            .compact_command
            .as_deref()
            .is_some_and(|command| text.split_whitespace().next() == Some(command));
        let combined =
            with_claimed_context(text, context, vendor().label).map_err(send_preparation_error)?;
        let turn = format!("{}-{}", vendor().id_prefix, ulid::Ulid::generate());
        let prepared = self
            .client
            .prepare_fenced(
                "session/prompt",
                prompt_params(&self.conversation, &combined, self.image_prompts),
                FencedKind::Prompt,
            )
            .map_err(send_preparation_error)?;
        let (write, registration) = prepared;
        {
            let mut state = timeout_at(deadline, self.state.lock()).await.map_err(|_| {
                fail(
                    ErrorCode::NativeNotDispatched,
                    "input preparation timed out",
                )
                .with_where(site("send.prepare"))
            })?;
            let opened_at = process_birth_boundary().map_err(send_preparation_error)?;
            if vendor().hooks.is_some() {
                await_newer_hook_tick(
                    opened_at,
                    (Instant::now() + Duration::from_millis(100)).min(deadline),
                )
                .await
                .map_err(send_preparation_error)?;
            }
            state.prepare(
                op_id.to_owned(),
                turn.clone(),
                manual_compaction_requested,
                wait_for_compaction,
                reply,
                opened_at,
            )?;
            state.arm_fenced(registration, &turn);
        }
        let unknown = Err(fail(
            ErrorCode::Unknown,
            "input may have applied and will not be resent",
        ));
        let dispatched = self.client.dispatch_fenced_write(write, deadline).await;
        match dispatched {
            Ok(()) => Ok(turn),
            Err(error) if native_no_write(error.code.as_str()) => {
                match timeout_at(deadline, self.state.lock()).await {
                    Ok(mut state) => match state.withdraw_unwritten(op_id) {
                        Ok(()) => Err(error.with_where(site("send.dispatch"))),
                        Err(_) => unknown,
                    },
                    _ => unknown,
                }
            }
            Err(_) => unknown,
        }
    }

    async fn begin_steer(&mut self, params: AgentCommandParams) -> Result<DispatchOutcome> {
        if vendor().hooks.is_none() && !self.steering {
            return Err(fail(ErrorCode::Unsupported, "does not support steer"));
        }
        if params.request_id.is_some() || params.args.as_object().is_none_or(|args| args.len() != 1)
        {
            return Err(fail(
                ErrorCode::Invalid,
                "steer accepts only args.text and an exact turn",
            ));
        }
        let turn_id = params
            .turn_id
            .as_deref()
            .filter(|turn| !turn.trim().is_empty())
            .ok_or_else(|| {
                fail(
                    ErrorCode::NativeNotDispatched,
                    "steer requires a captured turn",
                )
            })?;
        let text = params
            .input_text()
            .ok_or_else(|| fail(ErrorCode::Invalid, "steer requires args.text"))?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(fail(
                ErrorCode::FrameTooLarge,
                "steer exceeds the text bound",
            ));
        }
        if text.trim().is_empty() {
            return Err(fail(ErrorCode::Invalid, "steer text is empty"));
        }
        if self.state.lock().await.contains_secret(text) {
            return Err(fail(
                ErrorCode::SecretInPayload,
                "steer contains a known credential",
            ));
        }
        if params.command_id == self.start_command || self.stop.as_ref() == Some(&params.command_id)
        {
            return Err(fail(
                ErrorCode::SourceIntegrity,
                "command id belongs to another operation",
            ));
        }
        if !self.ready_for_dispatch() || self.native.transport.process_exit_observed() {
            return Err(fail(
                ErrorCode::Unknown,
                "steer session readiness is unresolved",
            ));
        }
        if self.steer_inflight.is_some() {
            return Err(fail(
                ErrorCode::Busy,
                "already has a steer awaiting its native receipt",
            ));
        }
        if vendor().hooks.is_none() {
            let steer = settings()
                .steer_mechanism
                .as_ref()
                .ok_or_else(|| fail(ErrorCode::Unsupported, "does not support steer"))?;
            let steer_method = steer.method.as_str();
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
            let (request, _guard) = self.client.prepare_fenced(
                steer_method,
                (steer.params)(&self.conversation, text, self.image_prompts),
                FencedKind::Steer(turn_id.into(), reply),
            )?;
            let outcome = match self.client.dispatch_fenced_write(request, deadline).await {
                Ok(()) => timeout_at(deadline, rx)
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
                    self.readiness = Readiness::ControlUnknown;
                    return Ok(DispatchOutcome::Immediate(json!({
                        "state":"unknown","turn_id":turn_id,"command_id":params.command_id,
                        "mechanism":steer_method,"reason":"ACP steer delivery unconfirmed"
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
            return Err(fail(
                ErrorCode::FrameTooLarge,
                "steer does not fit one PreInvocation response",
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
            return Err(fail(
                ErrorCode::SourceIntegrity,
                "deferred control receipt crossed generations",
            ));
        }
        if verb == AgentCommandVerb::Compact {
            return outcome;
        }
        if self.steer_inflight.is_none() {
            return Err(fail(
                ErrorCode::SourceIntegrity,
                "steer receipt is not live",
            ));
        }
        self.steer_inflight = None;
        outcome
    }

    pub async fn interrupt(&mut self, params: AgentCommandParams) -> Result<Value> {
        if params.request_id.is_some()
            || !params.args.as_object().is_none_or(|args| args.is_empty())
        {
            return Err(fail(
                ErrorCode::Invalid,
                "interrupt accepts no request target or args",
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
                fail(
                    ErrorCode::NativeNotDispatched,
                    "interrupt preparation timed out",
                )
            })?;
            if state.stopped || self.native.transport.process_exit_observed() {
                return Err(fail(
                    ErrorCode::NativeNotDispatched,
                    "native session is closed",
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
            return Err(fail(
                ErrorCode::SourceIntegrity,
                "command id belongs to another operation",
            ));
        }
        let dispatched = timeout_at(
            until,
            self.cancel_turn(op_id, turn_id, owner_control, until),
        )
        .await
        .map_err(|_| fail(ErrorCode::Unknown, "interrupt dispatch timed out"))?;
        match dispatched {
            Ok(()) => {
                let cancelled = wait_for_status(&mut settlement, until, |current| {
                    current.as_ref().and_then(|(settled_turn, cancelled)| {
                        (settled_turn == turn_id).then_some(*cancelled)
                    })
                })
                .await;
                if cancelled.is_none() {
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
                    interrupt_settlement_outcome(vendor().label, op_id, turn_id, cancelled)?;
                if owner_control {
                    outcome["interrupt_confirmed"] = json!(cancelled == Some(true));
                }
                Ok(outcome)
            }
            Err(error) if error.code == ErrorCode::NativeNotDispatched => Err(error),
            Err(error) if native_no_write(error.code.as_str()) => {
                Ok(json!({"state": "rejected", "reason": labeled("interrupt was not dispatched")}))
            }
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
        let dispatched = self
            .client
            .notify(
                "session/cancel",
                Some(json!(CancelNotification::new(self.conversation.clone()))),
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
            return unknown_snapshot(&params, &labeled("command identity is not live"));
        }
        let turn = params.turn_id.as_deref().or(live_turn);
        if let (Some(requested), Some(bound)) = (params.turn_id.as_deref(), live_turn)
            && requested != bound
        {
            return unknown_snapshot(&params, &labeled("snapshot turn binding is not live"));
        }
        let last = state
            .last_turn
            .as_ref()
            .filter(|last| turn.is_none_or(|turn| last.turn_id == turn));
        let result_known = last.is_some_and(|last| last.terminal);
        let mut status = if state.stopped {
            "stopped"
        } else if state.source_unknown || process_exited || !self.ready_for_dispatch() {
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
        let mut last_turn = serde_json::to_value(last)
            .map_err(|_| fail(ErrorCode::Internal, "turn snapshot could not be encoded"))?;
        if last_turn["status"] == "cancelled" {
            last_turn["status"] = json!("interrupted");
        }
        let evidence = turn.and_then(|turn_id| {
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
                last_turn = json!({"command_id": params.command_id, "turn_id": turn,
                    "status": "running", "terminal": false});
            }
            Some(TurnEvidence::NativeRunning) => {
                last_turn = json!({"turn_id": params.turn_id,
                    "status": "running", "terminal": false});
            }
            Some(TurnEvidence::NativeTerminal | TurnEvidence::Terminal) => {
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
        let snapshot = json!({"agent_id": self.agent, "generation": self.generation, "command_id": params.command_id,
            "state": status, "native_scope": self.scope, "native_ref": state.conversation,
            "active_turn": active_turn, "last_turn": last_turn,
            "source_unknown": state.source_unknown, "batch_unknown": state.batch_unknown,
            "process_exited": process_exited,
            "result_known": result_known, "usage": Value::Null,
            "turn_evidence": evidence.map(TurnEvidence::label),
            "diagnostics": self.client.diagnostic_error(Error::new(ErrorCode::Unknown, "")).diagnostics});
        if result_known {
            // Gap recovery must not settle a turn ahead of its queued messages.
            // If publication failed, the snapshot is still the terminal evidence.
            let published = state.sink.publication_barrier();
            drop(state);
            let _ = published.await;
        }
        Ok(snapshot)
    }

    pub async fn stop(&mut self, params: AgentStopParams) -> Result<Value> {
        self.stop_operation(params.command_id).await
    }

    async fn stop_operation(&mut self, command_id: String) -> Result<Value> {
        if command_id == self.start_command {
            return Err(fail(
                ErrorCode::SourceIntegrity,
                "command id belongs to another operation",
            ));
        }
        if !begin_stop(
            &mut self.stop,
            self.readiness == Readiness::Stopped,
            &command_id,
            vendor().label,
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
                        json!(CloseSessionRequest::new(self.conversation.clone())),
                        Instant::now() + CLOSE_TIMEOUT,
                    )
                    .await;
            }
            Ok(())
        };
        let native = async {
            let exit = if force {
                self.native.transport.terminate(true, deadline).await
            } else {
                self.native.close_gracefully(deadline).await
            };
            let observed = self.native.transport.process_exit_observed();
            release_exited_config(observed, &mut self.hook_config, &mut self.mcp_config);
            let output = if force {
                Ok(())
            } else if observed {
                self.native.drain_output(deadline).await
            } else {
                Err(fail(ErrorCode::Unknown, "exit is unconfirmed"))
            };
            (exit, output)
        };
        stop_owned_session(
            vendor().label,
            Some((deadline, deadline)),
            begin,
            native,
            drain_events(&mut self.event_task),
        )
        .await
        .map_err(|error| self.client.diagnostic_error(error))?;
        if ready {
            self.state.lock().await.ended().await?;
        }
        self.readiness = Readiness::Unavailable;
        Ok(())
    }
}

async fn drain_events(task: &mut Result<Option<JoinHandle<()>>>) -> Result<()> {
    if let Ok(Some(reader)) = task {
        *task = reader
            .await
            .map(|()| None)
            .map_err(|_| fail(ErrorCode::Unknown, "native event task failed"));
    }
    task.as_ref().map(|_| ()).map_err(Clone::clone)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TurnEvidence {
    Running,
    Terminal,
    NativeTerminal,
    NativeRunning,
    Exited,
}

impl TurnEvidence {
    fn label(self) -> &'static str {
        match self {
            Self::Running => "acp session/prompt pending",
            Self::Terminal => "acp session/prompt stopReason",
            Self::NativeTerminal => "native Stop hook behind session/list",
            Self::NativeRunning => "native PreInvocation run open",
            Self::Exited => "process exit with drained acp stream and no session/prompt reply",
        }
    }
}

pub(crate) fn exact_turn_evidence(
    state: &events::State,
    command_id: &str,
    turn_id: &str,
    session_selector: bool,
    live: bool,
    drained_exit: bool,
) -> Option<TurnEvidence> {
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

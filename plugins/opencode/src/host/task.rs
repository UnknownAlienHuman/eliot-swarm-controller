//! TaskAttempt binding for the same OpenCode server and event reader.

use super::*;
use eliot_core::api::{TaskTurnAction, TaskTurnCommand, TaskTurnControlState};
use eliot_core::{
    CommandScope, NativeEvent, TaskAttemptInitialSendParams, TaskAttemptStartParams,
    TaskNativeSession,
};
use eliot_plugin::peer::task_source::{self, TaskClock, TaskPublisher};
use tokio::task::JoinHandle;

#[derive(Clone)]
pub(crate) struct TaskSource {
    scope: CommandScope,
    publisher: TaskPublisher,
    secrets: SecretPolicy,
    peer: PeerClient,
    credential: String,
    progress: std::sync::Arc<eliot_plugin::runtime_progress::RuntimeProgressPulse>,
    turn_started_at: watch::Sender<Option<TaskClock>>,
    interrupt_guard: std::sync::Arc<tokio::sync::Mutex<()>>,
}

impl TaskSource {
    pub(crate) fn pulse_progress(&self, turn_id: &str, scope: &CommandScope) {
        let scope = serde_json::to_value(scope).ok();
        self.progress
            .pulse(Some(self.peer.clone()), turn_id, &self.credential, scope);
    }

    pub(crate) async fn retain(&self, kind: &str, native_id: String, data: Value) -> Result<()> {
        self.retain_for_scope(&self.scope, kind, native_id, data)
            .await
    }

    pub(crate) async fn retain_for_scope(
        &self,
        scope: &CommandScope,
        kind: &str,
        native_id: String,
        data: Value,
    ) -> Result<()> {
        self.retain_event(
            scope,
            NativeEvent {
                kind: kind.into(),
                native_id,
                data,
                ts: None,
            },
        )
        .await
    }

    async fn retain_event(&self, scope: &CommandScope, mut event: NativeEvent) -> Result<()> {
        let terminal = event.kind == "turn.completed";
        if terminal
            && let Some(started) = *self.turn_started_at.borrow()
            && let Some(elapsed) =
                task_source::task_active_elapsed_ms(started, task_source::task_clock_now()?)
        {
            event.data["active_elapsed_ms"] = json!(elapsed);
        }
        task_source::redact(&self.secrets, &event.native_id, &mut event.data)?;
        self.publisher.retain(scope.clone(), vec![event]).await?;
        if terminal {
            self.turn_started_at.send_replace(None);
        }
        Ok(())
    }

    pub(crate) async fn require_settled(&self) -> Result<()> {
        self.publisher.require_settled("OpenCode").await
    }
}

fn worker_exit(result: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> {
    result.map_err(|_| Error::new(ErrorCode::Unknown, "OpenCode Task Runtime worker closed"))?
}

async fn watch_runtime(
    source: TaskSource,
    attachment: eliot_plugin::peer::RuntimeAttachment,
    events: EventHandle,
    http: OpenCodeHttp,
    session_id: String,
) -> Result<()> {
    attachment.wait_for_loss().await?;
    let reason = "daemon_loss";
    let _guard = source.interrupt_guard.lock().await;
    let status = events.current_status().await?;
    let turn = status.active_turn_id.as_deref();
    let scope = status
        .turn_input
        .as_ref()
        .and_then(|input| input.scope.clone())
        .unwrap_or_else(|| source.scope.clone());
    let notice = eliot_core::task_revision_digest(
        format!(
            "opencode-runtime\0{}\0{}\0{reason}",
            scope.op_id,
            turn.unwrap_or_default()
        )
        .as_bytes(),
    );
    source
        .retain_for_scope(
            &scope,
            "turn.notice",
            notice.clone(),
            json!({
                "code":reason, "turn_id":turn
            }),
        )
        .await?;
    if let Some(turn) = turn
        && events.check_turn(turn).await?
    {
        source
            .publisher
            .journal
            .begin(
                notice,
                Some(scope.rev),
                "turn/interrupt",
                &json!({"threadId":session_id,"turnId":turn}),
            )
            .await?;
        let until = Instant::now() + RPC_TIMEOUT;
        let _ = http.interrupt(&session_id, until).await;
        events.await_terminal_until(turn, until).await?;
    }
    Err(Error::new(
        ErrorCode::TransportClosed,
        "OpenCode Task daemon-loss deadline elapsed",
    ))
}

struct TurnReceipt {
    digest: [u8; 32],
    turn_id: Option<String>,
    previous_turn_id: Option<String>,
    command_id: String,
    scope: CommandScope,
    corrections: Option<eliot_core::TaskInputCorrections>,
}

pub(super) struct TaskSession {
    scope: CommandScope,
    pub(super) native: TaskNativeSession,
    pub(super) server: OwnedServer,
    pub(super) events: EventHandle,
    source: TaskSource,
    publisher: JoinHandle<Result<()>>,
    watchdog: JoinHandle<Result<()>>,
    turn: Option<TurnReceipt>,
    prior_turns: std::collections::HashMap<String, TurnReceipt>,
}

impl Drop for TaskSession {
    fn drop(&mut self) {
        self.publisher.abort();
        self.watchdog.abort();
    }
}

impl TaskSession {
    pub(super) async fn wait_for_exit(&mut self) -> Result<()> {
        tokio::select! {
            () = self.server.wait_for_process_exit() => Ok(()),
            result = &mut self.publisher => worker_exit(result),
            result = &mut self.watchdog => worker_exit(result),
        }
    }

    pub(super) fn start_receipt(&self) -> Result<Value> {
        encode(&self.native)
    }

    fn require_owner(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if self.scope.execution_scope() != scope.execution_scope() {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Task control names a different Attempt",
            ));
        }
        Ok(())
    }

    async fn is_idle(&self) -> Result<bool> {
        let status = self.events.current_status().await?;
        Ok(status.ready
            && status.failure.is_none()
            && status.active_turn_id.is_none()
            && self.turn.as_ref().is_none_or(|receipt| {
                receipt.turn_id.as_ref().is_some_and(|turn_id| {
                    status
                        .last_turn
                        .as_ref()
                        .is_some_and(|turn| turn.turn_id == *turn_id && turn.terminal)
                })
            }))
    }

    async fn send(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskAttemptInitialSendParams = decode(raw, "invalid OpenCode Task input")?;
        params.validate()?;
        if params.scope.execution_scope() != self.scope.execution_scope() {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Task input differs from the authorized Attempt",
            ));
        }
        if params.config.effort_override.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode Task per-send effort override is unsupported",
            ));
        }
        if self.source.secrets.contains_native_secret(&params.text) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "OpenCode Task input contains a Runtime credential",
            ));
        }
        if params
            .correction_texts
            .iter()
            .any(|text| self.source.secrets.contains_native_secret(text))
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "OpenCode Task correction contains a Runtime credential",
            ));
        }
        let command_id = params
            .next_turn_op_id
            .as_ref()
            .or_else(|| params.corrections.as_ref().map(|proof| &proof.operation_id))
            .unwrap_or(&params.scope.op_id)
            .clone();
        let digest = journal::digest(raw)?;
        if let Some(previous) = self.prior_turns.get(&command_id).or_else(|| {
            self.turn
                .as_ref()
                .filter(|turn| turn.command_id == command_id)
        }) {
            if previous.digest != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "OpenCode Task input was already bound to different content",
                ));
            }
            let Some(turn_id) = &previous.turn_id else {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode Task input has no proven native delivery",
                ));
            };
            if let Some(corrections) = &previous.corrections {
                self.source
                    .retain_event(
                        &previous.scope,
                        task_source::correction_receipt(corrections, turn_id),
                    )
                    .await?;
            }
            return Ok(json!({"turn_id":turn_id}));
        }
        let correction = params.corrections.is_some();
        if params.scope.rev < self.scope.rev
            || (params.scope.rev == self.scope.rev && params.scope != self.scope)
            || (params.scope.rev > self.scope.rev && !correction)
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "OpenCode Task input revision is stale or lacks its correction proof",
            ));
        }
        if !self.is_idle().await? || self.publisher.is_finished() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "OpenCode Task source or execution lane is unavailable",
            ));
        }
        if (params.next_turn_op_id.is_some()
            || (params.scope.rev > self.scope.rev && self.turn.is_some()))
            && params.previous_turn_id.as_ref()
                != self.turn.as_ref().and_then(|turn| turn.turn_id.as_ref())
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "OpenCode Task input does not follow the exact retained terminal turn",
            ));
        }
        self.source
            .turn_started_at
            .send_replace(Some(task_source::task_clock_now()?));
        let scope = params.scope.clone();
        let previous_command = self.turn.take().map(|previous| {
            let id = previous.command_id.clone();
            self.prior_turns.insert(id.clone(), previous);
            id
        });
        self.turn = Some(TurnReceipt {
            digest,
            turn_id: None,
            previous_turn_id: params.previous_turn_id,
            command_id: command_id.clone(),
            scope: scope.clone(),
            corrections: params.corrections.clone(),
        });
        let native_text = if params.correction_texts.is_empty() {
            params.text.clone()
        } else {
            format!(
                "{}\n\n{}",
                params.text,
                params.correction_texts.join("\n\n")
            )
        };
        let turn_id = match self
            .events
            .prompt_turn(
                self.server.http(),
                &self.native.native_ref,
                &native_text,
                command_id,
                Vec::new(),
                Some(scope.clone()),
            )
            .await
        {
            Ok(turn_id) => turn_id,
            Err(outcome) => {
                let error = native_effect_error(outcome);
                if error.code == ErrorCode::NativeNotDispatched {
                    self.turn = previous_command.and_then(|id| self.prior_turns.remove(&id));
                    self.source.turn_started_at.send_replace(None);
                }
                return Err(error);
            }
        };
        self.turn.as_mut().expect("original input retained").turn_id = Some(turn_id.clone());
        if let Some(corrections) = &params.corrections {
            self.source
                .retain_event(
                    &scope,
                    task_source::correction_receipt(corrections, &turn_id),
                )
                .await?;
        }
        if scope.rev > self.scope.rev {
            self.scope = scope.clone();
        }
        Ok(json!({"turn_id":turn_id}))
    }

    async fn control(&self, raw: &Value) -> Result<Value> {
        let command: TaskTurnCommand = decode(raw, "invalid OpenCode Task turn control")?;
        command.validate()?;
        self.require_owner(&command.scope)?;
        if command.scope.rev != self.scope.rev || command.runtime_id != self.source.scope.op_id {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Task turn control does not match its Runtime revision",
            ));
        }
        let _guard = self.source.interrupt_guard.lock().await;
        let state = match command.action {
            TaskTurnAction::Steer { .. } => TaskTurnControlState::Unsupported,
            TaskTurnAction::Interrupt if self.events.check_turn(&command.turn_id).await? => {
                match self
                    .server
                    .http()
                    .interrupt(&self.native.native_ref, Instant::now() + RPC_TIMEOUT)
                    .await
                {
                    Ok(true) => TaskTurnControlState::Applied,
                    Ok(false)
                    | Err(HttpOutcome::Rejected { .. } | HttpOutcome::NotDispatched { .. }) => {
                        TaskTurnControlState::Refused
                    }
                    Err(HttpOutcome::Unknown { .. }) => TaskTurnControlState::Unknown,
                }
            }
            TaskTurnAction::Interrupt => TaskTurnControlState::Refused,
        };
        task_source::control_receipt(command, state, async |event| {
            self.source.retain_event(&self.scope, event).await
        })
        .await
    }

    pub(super) async fn stop(&mut self, best_effort: bool) -> Result<()> {
        let until = Instant::now() + RPC_TIMEOUT;
        let settled = async {
            let _guard = self.source.interrupt_guard.lock().await;
            let status = self.events.current_status().await?;
            if let Some(turn_id) = status.active_turn_id
                && self.events.check_turn(&turn_id).await?
            {
                let _ = self
                    .server
                    .http()
                    .interrupt(&self.native.native_ref, until)
                    .await;
                self.events.await_terminal_until(&turn_id, until).await?;
            }
            if !self.is_idle().await? {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode Task shutdown lacks exact terminal evidence",
                ));
            }
            self.server
                .verify_retention(&self.native.native_ref, until)
                .await?;
            self.events.drain_stop().await
        }
        .await;
        if settled.is_ok() || best_effort {
            self.server.terminate_leader(best_effort, until).await?;
        }
        settled
    }
}

impl OpenCodePlugin {
    pub(super) async fn task_dispatch(&mut self, method: &str, raw: &Value) -> Result<Value> {
        let Some(task) = self.task.as_mut() else {
            return if method.ends_with("readback") {
                Ok(Value::Null)
            } else {
                Err(Error::new(
                    ErrorCode::BadState,
                    "OpenCode Task has no retained native session",
                ))
            };
        };
        match method {
            "task.start_readback" => {
                let scope: CommandScope = decode(raw, "invalid OpenCode Task start readback")?;
                if scope == task.source.scope {
                    task.start_receipt()
                } else {
                    Ok(Value::Null)
                }
            }
            "task.initial_send" => task.send(raw).await,
            "task.initial_readback" => {
                let scope: CommandScope =
                    decode(&raw["scope"], "invalid OpenCode Task input scope")?;
                task.require_owner(&scope)?;
                let receipt = task.turn.as_ref().filter(|turn| {
                    turn.scope == scope
                        && raw["op_id"] == turn.command_id
                        && turn
                            .previous_turn_id
                            .as_ref()
                            .is_some_and(|id| raw["previous_turn_id"] == *id)
                });
                Ok(receipt
                    .and_then(|turn| turn.turn_id.as_ref())
                    .map_or(Value::Null, |id| json!({"turn_id":id})))
            }
            "task.turn_control" => task.control(raw).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode Task operation is unsupported",
            )),
        }
    }

    pub(super) async fn task_start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params: TaskAttemptStartParams = decode(raw, "invalid OpenCode Task start")?;
        params.validate()?;
        if let Some(receipt) = self.retained_start(Binding::from(&params.scope), raw)? {
            return Ok(receipt);
        }
        let session = self.launch_task(params, peer).await?;
        let response = session.start_receipt()?;
        self.task = Some(session);
        Ok(response)
    }

    async fn launch_task(
        &self,
        params: TaskAttemptStartParams,
        peer: &PeerClient,
    ) -> Result<TaskSession> {
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("OpenCode"))?;
        let profile = params.profile.as_object().ok_or_else(|| {
            Error::new(ErrorCode::ProfileError, "OpenCode Task profile is missing")
        })?;
        if profile.get("harness").and_then(Value::as_str) != Some("opencode")
            || profile.get("goal_audit_read_only").and_then(Value::as_bool) == Some(true)
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode Task requires OpenCode without the read-only Goal audit profile",
            ));
        }
        // Match ordinary launch: only frozen allow omits the denial;
        // legacy snapshots without this field retain the deny behavior.
        let native_subagents = profile.get("native_subagents").and_then(Value::as_str);
        let deny_native_subagents = native_subagents != Some("allow");
        let workspace = PathBuf::from(&params.workspace);
        let program = frozen_start_program(profile, "OpenCode")?;
        let data_root = PathBuf::from(&params.task_data_root);
        if !workspace.is_absolute()
            || !workspace.is_dir()
            || !data_root.is_absolute()
            || data_root.join("plugins") != Path::new(&initialized.store_root)
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Task workspace or data root differs from the owned Runtime",
            ));
        }
        let executable = std::env::current_exe().map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "OpenCode Task could not locate the Swarm executable",
            )
        })?;
        let hostname = eliot_core::parse_snapshot_cloud_hostname(profile);
        refuse_owner_project_mcp(&workspace, &executable, hostname.as_deref())?;
        let (requested_model, model_ref, _) = start_model_ref(profile)?;
        let model_ref = model_ref.ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "OpenCode Task requires a frozen model",
            )
        })?;
        let local_provider = start_local_provider(profile)?;
        verify_local_effort(
            local_provider.as_ref(),
            Some(&model_ref),
            model_ref.variant.as_deref(),
        )?;
        let TargetEnvironment {
            variables,
            mut secrets,
        } = target_environment(
            Some(&params.target_environment),
            profile.get("pass_env"),
            "OpenCode",
        )?;
        let mut environment: Vec<_> = variables
            .into_iter()
            .filter(|(key, _)| {
                !key.to_string_lossy()
                    .to_ascii_uppercase()
                    .starts_with("ELIOT_")
            })
            .collect();
        for (name, value) in [
            ("ELIOT_HOME", params.task_data_root.as_str()),
            ("ELIOT_TASK_CREDENTIAL", params.task_credential.as_str()),
            ("ELIOT_TASK_DATA_SCOPE", params.task_data_scope.as_str()),
            ("ELIOT_TASK_ID", params.scope.task.as_str()),
            ("ELIOT_TASK_ATTEMPT_ID", params.scope.attempt_id.as_str()),
            ("ELIOT_TASK_OP_ID", params.scope.op_id.as_str()),
        ] {
            environment.push((name.into(), value.into()));
        }
        secrets.extend([initialized.credential.clone(), params.task_credential]);
        let (journal, attachment) = self
            .runtime_source(Path::new(&initialized.store_root))
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "OpenCode Task journal is missing",
                )
            })?;
        let daemon = attachment.peer.clone();
        attachment.deadlines.send_replace(params.deadlines);
        let until = Instant::now() + START_ENVELOPE;
        let server = OwnedServer::spawn(
            ServerLaunch {
                program,
                workspace: workspace.clone(),
                instance_dir: initialized.instance_dir.clone().into(),
                store_root: initialized.store_root.clone().into(),
                agent_id: params.scope.attempt_id.clone(),
                retained_scope: params
                    .native_session
                    .as_ref()
                    .map(|session| session.native_scope.clone()),
                environment,
                model: requested_model,
                local_provider,
                owner_rules: None,
                frozen_pass_env: profile.get("pass_env").cloned(),
                swarm_executable: executable.clone(),
                swarm_data_dir: data_root,
                swarm_environment: Vec::new(),
                remote_mcp: None,
                native_subagents: native_subagents.map(str::to_owned),
                goal_audit_read_only: false,
                task_scope: true,
            },
            &secrets,
            until,
            &mut None,
        )
        .await?;
        let native_scope = server.native_scope().to_owned();
        let http = server.http().clone();
        verify_start_catalogue(
            &http,
            &format!("{}/{}", model_ref.provider_id, model_ref.id),
            model_ref.variant.as_deref(),
            phase_deadline(until, START_CATALOGUE_READY_BUDGET),
        )
        .await?;
        let (frames, stream) = http.subscribe(phase_deadline(until, RPC_TIMEOUT)).await?;
        let (_, connected, inventory) =
            observe_mcp_servers(&http, phase_deadline(until, RPC_TIMEOUT)).await;
        gate_mcp_inventory(inventory.as_deref())?;
        let documents = http.get_config(phase_deadline(until, RPC_TIMEOUT)).await?;
        let mut argv = vec![executable.to_string_lossy().into_owned()];
        argv.extend(eliot_plugin::native_cli::worker_swarm_mcp_args(
            &params.task_data_root,
            true,
        ));
        refuse_effective_owner_mcp(
            &documents,
            executable.to_str(),
            hostname.as_deref(),
            Some(&argv),
        )?;
        if !connected
            || !winning_managed_mcp_server(&documents).is_some_and(|entry| {
                entry.command.as_ref() == Some(&argv)
                    && entry.url.is_none()
                    && entry.environment.as_ref().is_none_or(|env| env.is_empty())
            })
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode Task MCP did not prove its exact Attempt transport",
            ));
        }

        let (native_ref, resumed) = match params.native_session {
            Some(retained) => {
                let resume_until = phase_deadline(until, RPC_TIMEOUT);
                let (queued, permissions, forms) = tokio::try_join!(
                    http.list_inbox(&retained.native_ref, resume_until),
                    http.list_permissions(&retained.native_ref, resume_until),
                    http.list_forms(&retained.native_ref, resume_until),
                )?;
                if !queued.is_empty() || !permissions.is_empty() || !forms.is_empty() {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "OpenCode retained Task session is not idle",
                    ));
                }
                (retained.native_ref, true)
            }
            None => {
                let permissions = deny_native_subagents.then(Self::subagent_deny_permissions);
                let created = http
                    .create_session(
                        &format!("eliot-task-{}", params.scope.attempt_id),
                        Some(&model_ref),
                        &workspace.to_string_lossy(),
                        permissions.as_deref(),
                        phase_deadline(until, RPC_TIMEOUT),
                        &mut None,
                    )
                    .await
                    .map_err(native_effect_error)?;
                (created.id, false)
            }
        };
        let session = http
            .get_session(&native_ref, phase_deadline(until, RPC_TIMEOUT))
            .await?;
        verify_task_session(
            &session,
            &native_ref,
            &model_ref,
            &workspace,
            deny_native_subagents,
        )
        .map_err(|field| {
            Error::new(
                ErrorCode::NativeReadback,
                format!("OpenCode Task session did not prove its {field}"),
            )
        })?;
        let native = TaskNativeSession {
            native_scope,
            native_ref,
        };
        let (source_publisher, publisher) = TaskPublisher::start(
            journal,
            initialized.credential.clone(),
            peer.clone(),
            daemon.clone(),
            RPC_TIMEOUT,
            "OpenCode",
        );
        let source = TaskSource {
            scope: params.scope.clone(),
            publisher: source_publisher,
            secrets: SecretPolicy::new(&secrets),
            peer: peer.clone().following(daemon.clone()),
            credential: initialized.credential.clone(),
            progress: std::sync::Arc::new(
                eliot_plugin::runtime_progress::RuntimeProgressPulse::default(),
            ),
            turn_started_at: watch::Sender::new(None),
            interrupt_guard: std::sync::Arc::new(tokio::sync::Mutex::new(())),
        };
        let events = crate::events::spawn(
            frames,
            stream,
            http.clone(),
            peer.clone().following(daemon.clone()),
            EventConfig {
                credential: initialized.credential.clone(),
                agent_id: params.scope.attempt_id.clone(),
                generation: params.scope.r#gen,
                secrets,
                runtime_source: None,
                task_source: Some(source.clone()),
            },
        );
        let watchdog = tokio::spawn(watch_runtime(
            source.clone(),
            attachment,
            events.clone(),
            http,
            native.native_ref.clone(),
        ));
        let task = TaskSession {
            scope: params.scope,
            native,
            server,
            events,
            source,
            publisher,
            watchdog,
            turn: None,
            prior_turns: std::collections::HashMap::new(),
        };
        if resumed {
            task.events
                .resume_ready(
                    task.native.native_scope.clone(),
                    task.native.native_ref.clone(),
                    json!({}),
                )
                .await?;
        } else {
            task.events
                .ready(
                    task.native.native_scope.clone(),
                    task.native.native_ref.clone(),
                    json!({}),
                )
                .await?;
        }
        Ok(task)
    }
}

fn encode(value: &impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "OpenCode Task receipt could not be encoded",
        )
    })
}

fn native_effect_error(outcome: HttpOutcome) -> Error {
    match outcome {
        HttpOutcome::NotDispatched { reason } => Error::new(ErrorCode::NativeNotDispatched, reason),
        HttpOutcome::Rejected { reason, .. } => Error::new(ErrorCode::NativeRejected, reason),
        HttpOutcome::Unknown { reason } => Error::new(ErrorCode::Unknown, reason),
    }
}

fn verify_task_session(
    session: &SessionInfo,
    native_ref: &str,
    model_ref: &ModelRef,
    workspace: &Path,
    deny_native_subagents: bool,
) -> std::result::Result<(), &'static str> {
    let (model_matches, effort_matches) =
        launch_model_readback(Some(model_ref), session.model.as_ref());
    if session.id != native_ref || session.parent_id.is_some() {
        Err("session identity")
    } else if !model_matches || !effort_matches {
        Err("model and effort")
    } else if !launch_location_matches(session, workspace) {
        Err("workspace")
    } else if deny_native_subagents && !OpenCodeHttp::session_subagent_deny_verified(session) {
        Err("native subagent denial")
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod task_session_readback_tests {
    use super::*;

    #[test]
    fn allowing_native_delegation_relaxes_only_the_deny_readback() {
        let workspace = std::env::current_dir().unwrap();
        let model = ModelRef {
            id: "model".into(),
            provider_id: "provider".into(),
            variant: Some("high".into()),
        };
        let mut session: SessionInfo = serde_json::from_value(json!({
            "id": "exact-session",
            "model": model,
            "location": {"directory": workspace.to_string_lossy()}
        }))
        .unwrap();
        let verify = |session: &SessionInfo, deny| {
            verify_task_session(session, "exact-session", &model, &workspace, deny)
        };
        assert_eq!(verify(&session, false), Ok(()));
        assert_eq!(verify(&session, true), Err("native subagent denial"));
        session.permissions = Some(OpenCodePlugin::subagent_deny_permissions());
        assert_eq!(verify(&session, true), Ok(()));
        assert_eq!(verify(&session, false), Ok(()));

        let mut different = session.clone();
        different.id = "another-session".into();
        assert_eq!(verify(&different, false), Err("session identity"));
        different = session.clone();
        different.parent_id = Some("native-parent".into());
        assert_eq!(verify(&different, false), Err("session identity"));
        different = session.clone();
        different.model.as_mut().unwrap().provider_id = "elsewhere".into();
        assert_eq!(verify(&different, false), Err("model and effort"));
        different = session.clone();
        different.model.as_mut().unwrap().variant = Some("low".into());
        assert_eq!(verify(&different, false), Err("model and effort"));
        different = session;
        different.location = None;
        assert_eq!(verify(&different, false), Err("workspace"));
    }
}

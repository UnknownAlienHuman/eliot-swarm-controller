//! TaskAttempt runtime boundary. It has its own immutable scope key and never
//! materializes an Agent row or Agent generation to reuse legacy dispatch.

use super::{PluginHost, build_process_environment};
use crate::common::now_ms;
use crate::platform;
use eliot_core::{
    CommandScope, Error, ErrorCode, ProcessIdentity, Result, TaskAttemptInitialSendParams,
    TaskAttemptStartParams, TaskNativeSession, TaskRevisionAck, TaskRevisionChangedParams,
    api::{RouteExecutableIdentity, RouteQualificationBinding},
};
use eliot_plugin::sync::LockExt;
use serde_json::{Map, Value};
use std::{path::PathBuf, time::Duration};
use tokio::time::Instant;

pub(super) struct TaskPluginRuntime {
    child: crate::platform::OwnedChild,
    _client: super::PluginClient,
    instance_dir: PathBuf,
    _stderr_drain: tokio::task::JoinHandle<()>,
}

#[derive(Clone, Debug)]
pub(crate) struct TaskAttemptRuntime {
    /// Start/Resume operation id plus the frozen TaskAttempt fence.
    pub scope: CommandScope,
    pub qualification: RouteQualificationBinding,
    pub executable: RouteExecutableIdentity,
    /// The process profile accepted by route qualification.
    pub profile: Value,
    pub workspace: PathBuf,
    pub card_digest: String,
    /// Caller-prepared explicit process environment from the approved profile.
    pub target_environment: Value,
    /// First business input, kept separate until native session custody commits.
    pub initial_input: String,
    /// Stable one-shot operation identity for the separate initial turn CAS.
    pub initial_turn_op_id: String,
    /// Stable stop operation reserved for a late launch receipt in the reducer.
    pub stop_op_id: String,
    /// Required to resume a previously recorded native session; never inferred.
    pub resume_session: Option<TaskNativeSession>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TaskRuntimeState {
    Ready,
    Unknown,
    Refused,
    Stopped,
    CustodyRetained,
}

#[derive(Clone, Debug)]
pub(crate) struct TaskRuntimeReceipt {
    pub scope: CommandScope,
    pub process: Option<ProcessIdentity>,
    pub native_session: Option<TaskNativeSession>,
    pub first_turn_id: Option<String>,
    pub state: TaskRuntimeState,
}

#[derive(Debug)]
pub(crate) struct TaskRuntimeError {
    pub error: Error,
    /// All progress known at the point of failure, for a durable caller receipt.
    pub receipt: TaskRuntimeReceipt,
}

impl PluginHost {
    fn retained_task_client(&self, scope: &CommandScope) -> Result<super::PluginClient> {
        scope.validate()?;
        self.state
            .task_plugins
            .lock_recover()
            .get(&scope.execution_scope())
            .map(|runtime| runtime._client.clone())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "Task runtime plugin is not retained for this ExecutionScope",
                )
            })
    }

    fn decode_task_revision_ack(
        request: &TaskRevisionChangedParams,
        value: Value,
    ) -> Result<TaskRevisionAck> {
        let ack: TaskRevisionAck = serde_json::from_value(value).map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Task revision operation omitted a valid ACK",
            )
        })?;
        if ack.scope != request.scope {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task revision ACK scope does not match its request",
            ));
        }
        if ack.task_md_digest != request.task_md_digest {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task revision ACK digest does not match its request",
            ));
        }
        Ok(ack)
    }

    async fn record_native_session(
        &self,
        scope: &CommandScope,
        native_session: &TaskNativeSession,
    ) -> Result<bool> {
        let change = self.state.store.lock().await.record_task_native_session(
            scope,
            &native_session.native_scope,
            &native_session.native_ref,
            now_ms(),
        )?;
        self.state.bus.publish(&change.events);
        Ok(change.value)
    }

    /// Read whether the retained native runtime has drained the old turn.
    /// This is a read-only Task-scoped call and never changes Store state.
    pub(crate) async fn task_revision_ready(&self, scope: &CommandScope) -> Result<bool> {
        let client = self.retained_task_client(scope)?;
        let value = client
            .call(
                "task.revision_ready",
                serde_json::to_value(scope).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task revision-ready scope could not be encoded",
                    )
                })?,
                Instant::now() + Duration::from_secs(90),
            )
            .await?;
        value.as_bool().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Task revision readiness omitted its drained result",
            )
        })
    }

    /// Apply one Store-authorized revision at the native safe boundary.
    pub(crate) async fn apply_task_revision(
        &self,
        request: &TaskRevisionChangedParams,
    ) -> Result<TaskRevisionAck> {
        request.validate()?;
        let client = self.retained_task_client(&request.scope)?;
        let value = client
            .call(
                "task.revision_changed",
                serde_json::to_value(request).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task revision params could not be encoded",
                    )
                })?,
                Instant::now() + Duration::from_secs(90),
            )
            .await?;
        Self::decode_task_revision_ack(request, value)
    }

    /// Read back the native revision after an uncertain revision update.
    pub(crate) async fn read_task_revision(
        &self,
        request: &TaskRevisionChangedParams,
    ) -> Result<Option<TaskRevisionAck>> {
        request.validate()?;
        let client = self.retained_task_client(&request.scope)?;
        let value = client
            .call(
                "task.revision_readback",
                serde_json::to_value(request).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task revision readback params could not be encoded",
                    )
                })?,
                Instant::now() + Duration::from_secs(90),
            )
            .await?;
        if value.is_null() {
            return Ok(None);
        }
        Self::decode_task_revision_ack(request, value).map(Some)
    }

    /// Send a business turn using the retained runtime and the exact revision
    /// scope. The native response must contain the exact turn identity.
    pub(crate) async fn send_task_revision_turn(
        &self,
        scope: &CommandScope,
        text: &str,
    ) -> Result<String> {
        let request = TaskAttemptInitialSendParams {
            scope: scope.clone(),
            text: text.to_owned(),
        };
        request.validate()?;
        let client = self.retained_task_client(scope)?;
        let value = client
            .call(
                "task.initial_send",
                serde_json::to_value(request).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task revision turn params could not be encoded",
                    )
                })?,
                Instant::now() + Duration::from_secs(90),
            )
            .await?;
        value
            .get("turn_id")
            .and_then(Value::as_str)
            .filter(|turn_id| !turn_id.trim().is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Task revision turn omitted its exact turn ID",
                )
            })
    }

    /// Read the live native session for the original start scope. Lack of a
    /// retained client or native-session evidence is intentionally inconclusive;
    /// callers must not turn it into an absence proof.
    pub(crate) async fn read_live_task_start(
        &self,
        scope: &CommandScope,
    ) -> Result<Option<TaskNativeSession>> {
        scope.validate()?;
        let client = match self
            .state
            .task_plugins
            .lock_recover()
            .get(&scope.execution_scope())
            .map(|runtime| runtime._client.clone())
        {
            Some(client) => client,
            None => return Ok(None),
        };
        let value = client
            .call(
                "task.start_readback",
                serde_json::to_value(scope).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task start-readback scope could not be encoded",
                    )
                })?,
                Instant::now() + Duration::from_secs(90),
            )
            .await?;
        if value.is_null() {
            return Ok(None);
        }
        let native_scope = value
            .get("native_scope")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let native_ref = value
            .get("native_ref")
            .and_then(Value::as_str)
            .map(str::to_owned);
        task_native_session(&native_scope, &native_ref)
    }

    /// Immediately recheck the Store's current Attempt, start intent,
    /// qualification and executable binding before any process is created.
    /// The router performs `begin_task_start`; this method never repeats that
    /// transition.
    pub(crate) async fn authorize_task_start(
        &self,
        scope: &CommandScope,
        qualification: &RouteQualificationBinding,
        executable: &RouteExecutableIdentity,
    ) -> Result<bool> {
        scope.validate()?;
        let store = self.state.store.lock().await;
        store.authorize_task_runtime_dispatch(scope, qualification, executable, now_ms())
    }

    /// Start API implemented by the TaskAttempt actor path. The operation
    /// returns structured progress on every refusal or uncertain effect.
    pub(crate) async fn start_task(
        &self,
        request: TaskAttemptRuntime,
    ) -> std::result::Result<TaskRuntimeReceipt, Box<TaskRuntimeError>> {
        let mut receipt = TaskRuntimeReceipt {
            scope: request.scope.clone(),
            process: None,
            native_session: request.resume_session.clone(),
            first_turn_id: None,
            state: TaskRuntimeState::Refused,
        };
        let result = async {
            request.scope.validate()?;
            let harness = request.qualification.target.harness.as_str();
            if request.profile.get("harness").and_then(Value::as_str) != Some(harness)
                || !request.workspace.is_dir()
                || !request.target_environment.is_object()
                || request.initial_input.trim().is_empty()
                || request.initial_input.contains('\0')
                || request.initial_turn_op_id.trim().is_empty()
                || request.stop_op_id.trim().is_empty()
            {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Task runtime start profile, workspace, environment, or first input is invalid",
                ));
            }
            if !self
                .authorize_task_start(&request.scope, &request.qualification, &request.executable)
                .await?
            {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task start was superseded or its route qualification changed before spawn",
                ));
            }
            let built = build_process_environment(&request.profile)?;
            let supplied: Map<String, Value> = request
                .target_environment
                .as_object()
                .cloned()
                .ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "Task target environment is invalid")
                })?;
            if built != supplied {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Task target environment differs from the approved process profile",
                ));
            }
            self.start_task_process(&request, &mut receipt).await
        }
        .await;
        match result {
            Ok(()) => {
                receipt.state = TaskRuntimeState::Ready;
                Ok(receipt)
            }
            Err(error) => {
                let custody_or_effect_uncertain = matches!(
                    error.code,
                    ErrorCode::Unknown
                        | ErrorCode::ProcessIdentity
                        | ErrorCode::ProcessCustodyUnknown
                        | ErrorCode::ProcessCustodyUnproven
                );
                receipt.state = if receipt.process.is_some() || custody_or_effect_uncertain {
                    TaskRuntimeState::Unknown
                } else {
                    TaskRuntimeState::Refused
                };
                Err(Box::new(TaskRuntimeError { error, receipt }))
            }
        }
    }

    async fn start_task_process(
        &self,
        request: &TaskAttemptRuntime,
        receipt: &mut TaskRuntimeReceipt,
    ) -> Result<()> {
        let intent = {
            let store = self.state.store.lock().await;
            store.task_runtime_intent(&request.scope)?
        }
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task start intent was not found"))?;
        let scope_key = task_scope_key(&request.scope);
        let generation = request.scope.r#gen;
        let namespace = intent.custody_namespace.clone();
        if namespace.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnrecorded,
                "Task start intent has no process custody namespace",
            ));
        }
        let key = super::AgentKey {
            id: scope_key.clone(),
            generation,
        };
        let (instance_dir, credential) = self.create_instance_dir(&key)?;
        let harness = request.qualification.target.harness.as_str();
        let command = self.plugin_command(harness, &request.workspace, false)?;
        if !self
            .authorize_task_start(&request.scope, &request.qualification, &request.executable)
            .await?
        {
            super::remove_empty_instance_dir(&instance_dir);
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Task start was superseded before plugin spawn",
            ));
        }
        let mut command = self
            .state
            .agent_custodies
            .spawn(&scope_key, || {
                crate::platform::OwnedChild::spawn_agent(
                    command,
                    &namespace,
                    &scope_key,
                    generation,
                    crate::harness_capabilities::HarnessCapabilities::of(harness)
                        .windows_detached_stdio,
                )
            })
            .map_err(|spawn_error| match spawn_error {
                crate::platform::custody::AgentSpawnError::NotSpawned(error)
                | crate::platform::custody::AgentSpawnError::ProgramUnrunnable(error) => {
                    error.with_code(ErrorCode::NativeNotDispatched)
                }
                crate::platform::custody::AgentSpawnError::Uncertain(error) => {
                    error.with_code(ErrorCode::Unknown)
                }
            })?;
        let identity = command.root_process_identity()?;
        receipt.process = Some(identity.clone());
        self.state.store.lock().await.record_task_runtime_process(
            &request.scope,
            &identity,
            now_ms(),
        )?;

        let stdin = command.take_stdin().ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessPipes,
                "Codex Task plugin has no stdin pipe",
            )
        })?;
        let stdout = command.take_stdout().ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessPipes,
                "Codex Task plugin has no stdout pipe",
            )
        })?;
        let mut stderr = command.take_stderr().ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessPipes,
                "Codex Task plugin has no stderr pipe",
            )
        })?;
        let stderr_drain = tokio::spawn(async move {
            let mut sink = tokio::io::sink();
            let _ = tokio::io::copy(&mut stderr, &mut sink).await;
        });
        let connection = super::PluginConnection::new(stdout, stdin);
        let client = connection.client();
        let _manifest = client
            .call(
                "initialize",
                serde_json::json!({
                    "protocol": "eliot-plugin/1",
                    "credential": credential,
                    "instance_dir": instance_dir.to_string_lossy(),
                    "store_root": self.state.data_root.join("plugins").to_string_lossy(),
                    "config": {}
                }),
                Instant::now() + Duration::from_secs(30),
            )
            .await?;
        self.state.task_plugins.lock_recover().insert(
            request.scope.execution_scope(),
            TaskPluginRuntime {
                child: command,
                _client: client.clone(),
                instance_dir: instance_dir.clone(),
                _stderr_drain: stderr_drain,
            },
        );

        let start_params = TaskAttemptStartParams {
            scope: request.scope.clone(),
            profile: request.profile.clone(),
            workspace: request.workspace.to_string_lossy().into_owned(),
            target_environment: request.target_environment.clone(),
            native_session: request.resume_session.clone(),
        };
        let native = client
            .call(
                "task.start",
                serde_json::to_value(start_params).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task plugin start params could not be encoded",
                    )
                })?,
                Instant::now() + Duration::from_secs(90),
            )
            .await;
        let native = match native {
            Ok(native) => native,
            Err(error) => {
                return Err(error.with_code(ErrorCode::Unknown));
            }
        };
        let native_session = TaskNativeSession {
            native_scope: native
                .get("native_scope")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    Error::new(ErrorCode::NativeReadback, "Task start omitted native scope")
                })?
                .to_owned(),
            native_ref: native
                .get("native_ref")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Task start omitted native session ID",
                    )
                })?
                .to_owned(),
        };
        native_session.validate()?;
        let revised = self
            .record_native_session(&request.scope, &native_session)
            .await?;
        receipt.native_session = Some(native_session.clone());
        if revised {
            // The native session was started under the old frozen scope, but
            // Store has already accepted the edited revision and scheduled its
            // safe-boundary intent. Do not send the stale first turn.
            return Ok(());
        }

        if request.resume_session.is_some() {
            // A replacement endpoint starts with the current fence. Verify its
            // card at the native boundary before reusing or starting a turn.
            self.apply_task_revision(&TaskRevisionChangedParams {
                scope: request.scope.clone(),
                task_md_digest: request.card_digest.clone(),
            })
            .await?;
        }

        match (intent.initial_turn_state, intent.turn_id.as_deref()) {
            (Some(eliot_store::TaskDispatchState::Applied), Some(turn_id))
                if !turn_id.trim().is_empty() =>
            {
                // The Store validates that this exact stored business turn
                // still belongs to the current Running Attempt before a
                // resumed native endpoint can be exposed as Ready.
                let native_session = receipt.native_session.as_ref().ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Task resume omitted its persisted native session",
                    )
                })?;
                let resumed = self.state.store.lock().await.record_task_resume(
                    &request.scope,
                    &native_session.native_scope,
                    &native_session.native_ref,
                    now_ms(),
                )?;
                self.state.bus.publish(&resumed.events);
                if !resumed.value {
                    // An edit may have won the race after the native session
                    // was recorded. Re-run the exact session receipt so the
                    // Store can reconcile the stale start and retain the new
                    // revision intent without replaying its old turn.
                    if self
                        .record_native_session(&request.scope, native_session)
                        .await?
                    {
                        return Ok(());
                    }
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Task resume was not accepted for the current Attempt",
                    ));
                }
                receipt.first_turn_id = Some(turn_id.to_owned());
                return Ok(());
            }
            (
                Some(
                    eliot_store::TaskDispatchState::Sending
                    | eliot_store::TaskDispatchState::Unknown,
                ),
                _,
            ) => {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Task initial turn was previously dispatched with an unresolved outcome; it was not repeated",
                ));
            }
            (Some(eliot_store::TaskDispatchState::Applied), _) => {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Task initial turn is marked applied but its exact turn ID is missing",
                ));
            }
            _ => {}
        }

        let begin = self.state.store.lock().await.begin_task_initial_turn(
            &request.scope,
            &request.initial_turn_op_id,
            now_ms(),
        )?;
        if !begin {
            // A concurrent edit can supersede the old start after the native
            // session is opened but before its first turn fence is claimed.
            // Re-recording the exact native identity lets Store schedule the
            // replacement revision and proves that no stale turn is needed.
            if self
                .record_native_session(&request.scope, &native_session)
                .await?
            {
                return Ok(());
            }
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Task initial turn was already dispatched or superseded",
            ));
        }
        let send = TaskAttemptInitialSendParams {
            scope: request.scope.clone(),
            text: request.initial_input.clone(),
        };
        let turn = client
            .call(
                "task.initial_send",
                serde_json::to_value(send).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task initial-send params could not be encoded",
                    )
                })?,
                Instant::now() + Duration::from_secs(90),
            )
            .await;
        let turn = match turn {
            Ok(turn) => turn,
            Err(error) => {
                if let Some(native_session) = receipt.native_session.as_ref()
                    && self
                        .record_native_session(&request.scope, native_session)
                        .await?
                {
                    // The old scope was superseded while the transport call
                    // was in flight. Its outcome remains a stale native turn;
                    // the Store already owns the replacement revision.
                    return Ok(());
                }
                let _ = self
                    .state
                    .store
                    .lock()
                    .await
                    .mark_task_turn_unknown(&request.scope, now_ms());
                return Err(error.with_code(ErrorCode::Unknown));
            }
        };
        let turn_id = turn
            .get("turn_id")
            .and_then(Value::as_str)
            .filter(|turn_id| !turn_id.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Task initial turn omitted its exact turn ID",
                )
            })?
            .to_owned();
        let change = self.state.store.lock().await.record_task_turn(
            &request.scope,
            &request.initial_turn_op_id,
            &turn_id,
            &request.stop_op_id,
            now_ms(),
        )?;
        self.state.bus.publish(&change.events);
        receipt.first_turn_id = Some(turn_id);
        if !change.value {
            if let Some(native_session) = receipt.native_session.as_ref()
                && self
                    .record_native_session(&request.scope, native_session)
                    .await?
            {
                // record_task_turn deliberately returns false for a stale
                // receipt after edit. Reconcile the original native session
                // so the old start is not reclassified as unknown.
                return Ok(());
            }
            return Err(Error::new(
                ErrorCode::Unknown,
                "Task first turn was accepted by Codex after its Attempt launch fence closed",
            ));
        }
        Ok(())
    }

    /// Stop one exact TaskAttempt using its caller-owned stop operation scope.
    /// Store persists the proof only after platform containment confirms it.
    pub(crate) async fn stop_task(
        &self,
        scope: CommandScope,
    ) -> std::result::Result<TaskRuntimeReceipt, Box<TaskRuntimeError>> {
        let mut receipt = TaskRuntimeReceipt {
            scope: scope.clone(),
            process: None,
            native_session: None,
            first_turn_id: None,
            state: TaskRuntimeState::Unknown,
        };
        let result = async {
            scope.validate()?;
            if !self
                .state
                .store
                .lock()
                .await
                .begin_task_stop(&scope, now_ms())?
            {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task stop intent was already dispatched or superseded",
                ));
            }
            let intent = {
                let store = self.state.store.lock().await;
                store.task_runtime_intent(&scope)?
            }
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task stop intent was not found"))?;
            receipt.native_session = task_native_session(&intent.native_scope, &intent.native_ref)?;
            let Some(identity) = intent.process_identity.clone() else {
                let proof = eliot_store::TaskStopProof::ConfirmedAbsent {
                    observed_at_ms: now_ms(),
                };
                let change = self.state.store.lock().await.record_task_stop_proof(
                    &scope,
                    &proof,
                    now_ms(),
                )?;
                self.state.bus.publish(&change.events);
                self.retire_task_plugin(&scope);
                receipt.state = TaskRuntimeState::Stopped;
                return Ok(());
            };
            receipt.process = Some(identity.clone());
            let namespace = intent.custody_namespace.clone();
            if namespace.trim().is_empty() {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task stop has no recorded custody namespace",
                ));
            }
            let scope_key = task_scope_key(&scope);
            let generation = scope.r#gen;
            let terminated = tokio::task::spawn_blocking(move || {
                platform::custody::terminate_recorded_task_custody(
                    &namespace, &scope_key, generation, &identity,
                )
            })
            .await
            .map_err(|_| Error::new(ErrorCode::Unknown, "Task custody stop task failed"))??;
            let proof = match terminated {
                platform::custody::TaskCustodyTermination::AlreadyClosed
                | platform::custody::TaskCustodyTermination::TerminatedAndClosed => {
                    eliot_store::TaskStopProof::ProcessExited {
                        identity: receipt.process.clone().expect("captured above"),
                        exit_code: None,
                        observed_at_ms: now_ms(),
                    }
                }
            };
            let change =
                self.state
                    .store
                    .lock()
                    .await
                    .record_task_stop_proof(&scope, &proof, now_ms())?;
            self.state.bus.publish(&change.events);
            self.retire_task_plugin(&scope);
            receipt.state = TaskRuntimeState::Stopped;
            Ok(())
        }
        .await;
        match result {
            Ok(()) => Ok(receipt),
            Err(error) => {
                receipt.state = if error.code == ErrorCode::NativeNotDispatched {
                    TaskRuntimeState::Refused
                } else {
                    TaskRuntimeState::CustodyRetained
                };
                Err(Box::new(TaskRuntimeError { error, receipt }))
            }
        }
    }

    /// Restart readback is intentionally separate from Task state settlement;
    /// Router commits its `RecoveryEvidence` with the Store reducer.
    pub(crate) async fn recover_task_custody(
        &self,
        intent: &eliot_store::TaskRuntimeIntent,
    ) -> Result<TaskRuntimeReceipt> {
        let mut receipt = TaskRuntimeReceipt {
            scope: intent.scope.clone(),
            process: intent.process_identity.clone(),
            native_session: task_native_session(&intent.native_scope, &intent.native_ref)?,
            first_turn_id: intent.turn_id.clone(),
            state: TaskRuntimeState::Unknown,
        };
        let Some(identity) = &intent.process_identity else {
            return Ok(receipt);
        };
        let namespace = intent.custody_namespace.clone();
        if namespace.trim().is_empty() {
            receipt.state = TaskRuntimeState::CustodyRetained;
            return Ok(receipt);
        };
        let scope_key = task_scope_key(&intent.scope);
        let generation = intent.scope.r#gen;
        let identity = identity.clone();
        let termination = tokio::task::spawn_blocking(move || {
            platform::custody::terminate_recorded_task_custody(
                &namespace, &scope_key, generation, &identity,
            )
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unknown, "Task custody recovery task failed"))??;
        receipt.state = match termination {
            platform::custody::TaskCustodyTermination::AlreadyClosed
            | platform::custody::TaskCustodyTermination::TerminatedAndClosed => {
                TaskRuntimeState::Stopped
            }
        };
        if receipt.state == TaskRuntimeState::Stopped {
            self.retire_task_plugin(&intent.scope);
        }
        Ok(receipt)
    }

    fn retire_task_plugin(&self, scope: &CommandScope) {
        if let Some(runtime) = self
            .state
            .task_plugins
            .lock_recover()
            .remove(&scope.execution_scope())
        {
            runtime._stderr_drain.abort();
            drop(runtime.child);
            super::remove_empty_instance_dir(&runtime.instance_dir);
        }
    }
}

/// Stable opaque key used only by local process containment and Job naming.
/// It is never parsed as an Agent id and never written to the Agent table.
pub(crate) fn task_scope_key(scope: &CommandScope) -> String {
    format!("task-{}-{}", scope.task, scope.attempt_id)
}

fn task_native_session(
    native_scope: &Option<String>,
    native_ref: &Option<String>,
) -> Result<Option<TaskNativeSession>> {
    match (native_scope, native_ref) {
        (Some(native_scope), Some(native_ref)) => {
            let value = TaskNativeSession {
                native_scope: native_scope.clone(),
                native_ref: native_ref.clone(),
            };
            value.validate()?;
            Ok(Some(value))
        }
        (None, None) => Ok(None),
        _ => Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "Task native session binding is incomplete",
        )),
    }
}

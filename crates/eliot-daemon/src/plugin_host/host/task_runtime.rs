//! TaskAttempt runtime boundary. It has its own immutable scope key and never
//! materializes an Agent row or Agent generation to reuse legacy dispatch.

use super::{
    PluginEndpoint, PluginHost, RunningPlugin, TaskPluginEntry, TaskPluginProcess,
    build_process_environment, diagnose_error, mcp_sources, open_runtime_journal,
    prepare_target_path, source_secret_snapshot,
};
use crate::common::now_ms;
use crate::platform;
use eliot_core::{
    AttemptRole, AttemptStatus, CommandScope, Error, ErrorCode, ProcessIdentity, Result,
    RuntimeDeadlines, SecretPolicy, TaskAttemptInitialSendParams, TaskAttemptStartParams,
    TaskNativeSession, TaskRevisionAck, TaskRevisionChangedParams,
    api::{
        RouteExecutableIdentity, RouteQualificationBinding, TaskDefinition, TaskKind,
        TaskTurnAction, TaskTurnControlReceipt,
    },
};
use eliot_plugin::sync::LockExt;
use eliot_store::{
    Store, TaskDetectorSteer, TaskDispatchState, TaskIntentKind, TaskIntentWork, TaskTurnAdmission,
};
use serde_json::{Map, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use tokio::time::Instant;
use ulid::Ulid;

const REPORT_SUBMISSION_GUIDANCE: &str = "\n\nSubmit the complete report required by the Task criteria in task.done text. Swarm saves that text as the report artifact. Include the findings and evidence themselves. A link, file path, or note that the report was sent elsewhere does not deliver the report.";

#[derive(Clone, Debug)]
pub(crate) struct TaskAttemptRuntime {
    /// Start/Resume operation id plus the frozen TaskAttempt fence.
    pub scope: CommandScope,
    pub deadlines: RuntimeDeadlines,
    pub qualification: RouteQualificationBinding,
    pub executable: RouteExecutableIdentity,
    /// The process profile accepted by route qualification.
    pub profile: Value,
    pub workspace: PathBuf,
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
    pub external_adoption: bool,
    pub retained_adopted_workspace: bool,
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
    pub pre_native_auth_exit: Option<(ProcessIdentity, i64, String)>,
    pub exit_code: Option<i32>,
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

struct TaskPluginAttachment {
    live_edits: bool,
    command: crate::platform::OwnedChild,
    connection: super::PluginConnection,
    capture: eliot_plugin::StderrCapture,
    identity: eliot_core::ProcessIdentity,
    instance_dir: std::path::PathBuf,
    journal: eliot_plugin::peer::journal::Journal,
    source_credentials: Arc<[String]>,
    credential: String,
}

impl PluginEndpoint {
    async fn call(&self, method: &str, params: Value, deadline: Instant) -> Result<Value> {
        self.client
            .call(method, params, deadline)
            .await
            .map_err(|error| diagnose_error(error, &self.stderr, &self.source_credentials))
    }

    async fn call_task_effect(
        &self,
        scope: &CommandScope,
        op_id: &str,
        method: &str,
        params: Value,
    ) -> Result<Value> {
        self.begin_task_effect(scope, op_id, method, &params)
            .await?;
        self.call(method, params, Instant::now() + Duration::from_secs(90))
            .await
    }

    async fn begin_task_effect(
        &self,
        scope: &CommandScope,
        op_id: &str,
        method: &str,
        params: &Value,
    ) -> Result<()> {
        let mut retained = params.clone();
        if let Some(object) = retained.as_object_mut() {
            object.remove("task_credential");
            object.remove("task_stop_secret");
            object.remove("target_environment");
        }
        self.journal
            .begin(op_id.to_owned(), Some(scope.rev), method, &retained)
            .await
    }
}

fn current_task_input_context(
    store: &Store,
    scope: &CommandScope,
    runtime: &ProcessIdentity,
    preparing: bool,
) -> Result<(CommandScope, TaskDefinition, AttemptRole)> {
    let unauthorized = || {
        Error::new(
            ErrorCode::NativeNotDispatched,
            "Task context has no authorized Runtime revision for this input",
        )
    };
    let intent = store.task_runtime_intent(scope)?.ok_or_else(unauthorized)?;
    let (task, definition) = store.task_definition(&intent.scope.task)?;
    let (attempt, _) = store.task_execution_projection(&intent.scope.task)?;
    let Some(attempt) = attempt else {
        return Err(unauthorized());
    };
    if task.rev != intent.scope.rev
        || task.r#gen != intent.scope.r#gen
        || intent.process_identity.as_ref() != Some(runtime)
        || intent.scope.validate_for(&attempt).is_err()
        || !attempt
            .role
            .matches_task(task.status, task.held_reason.as_deref())
        || !matches!(
            attempt.status,
            AttemptStatus::Starting | AttemptStatus::Running
        )
        || !match (intent.intent_kind, intent.dispatch_state) {
            (TaskIntentKind::Start, TaskDispatchState::Sending | TaskDispatchState::Applied)
            | (TaskIntentKind::RevisionChanged, TaskDispatchState::Applied) => {
                store.task_input_uses_current_source(&intent.scope)?
            }
            (TaskIntentKind::RevisionChanged, TaskDispatchState::Sending) => {
                intent.revision_input_operation.is_some()
                    && store.task_input_uses_current_source(&intent.scope)?
            }
            (TaskIntentKind::RevisionChanged, TaskDispatchState::Planned) if preparing => {
                store.task_source_runtime(&intent.scope)?.is_some()
            }
            _ => false,
        }
    {
        return Err(unauthorized());
    }
    Ok((intent.scope, definition, attempt.role))
}

impl PluginHost {
    pub(crate) fn controls_task_attempt(&self, scope: &CommandScope) -> bool {
        self.state
            .running
            .lock_recover()
            .task(&scope.execution_scope())
            .is_some()
    }

    pub(crate) fn task_runtime_lacks_live_edits(&self, scope: &CommandScope) -> bool {
        self.state
            .running
            .lock_recover()
            .task(&scope.execution_scope())
            .is_some_and(|entry| !entry.live_edits)
    }

    /// Ask Muse to prove that its retained native Task turn is still the exact
    /// idle boundary before the daemon reserves a correction input.
    pub(crate) async fn task_input_ready(&self, scope: &CommandScope) -> Result<bool> {
        scope.validate()?;
        let intent = self
            .state
            .store
            .lock()
            .await
            .task_runtime_intent(scope)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "Task input readiness has no retained Runtime intent",
                )
            })?;
        if !eliot_core::api::HarnessCapabilities::of(&intent.attempt.route_binding.harness)
            .task_input_readiness_probe
        {
            return Ok(true);
        }
        let ready = self
            .retained_task_plugin(scope)?
            .call(
                "task.input_ready",
                serde_json::to_value(scope).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task input readiness scope could not be encoded",
                    )
                })?,
                Instant::now() + Duration::from_secs(90),
            )
            .await?;
        ready.get("ready").and_then(Value::as_bool).ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Muse Task readiness omitted its exact idle-boundary result",
            )
        })
    }

    fn task_plugin(&self, scope: &CommandScope) -> Option<PluginEndpoint> {
        self.state
            .running
            .lock_recover()
            .task(&scope.execution_scope())
            .map(|entry| entry.endpoint.clone())
    }

    fn retained_task_plugin(&self, scope: &CommandScope) -> Result<PluginEndpoint> {
        scope.validate()?;
        self.task_plugin(scope).ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "Task runtime plugin is not retained for this ExecutionScope",
            )
        })
    }

    pub(crate) async fn dispatch_task_turn_control(
        &self,
        admission: &TaskTurnAdmission,
        action: TaskTurnAction,
    ) -> Result<()> {
        let scope = &admission.receipt.scope;
        let endpoint = self
            .state
            .running
            .lock_recover()
            .task(&scope.execution_scope())
            .filter(|entry| entry.identity == admission.identity)
            .map(|entry| entry.endpoint.clone())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "The original Task Runtime is no longer attached",
                )
            })?;
        let command = admission.command(action);
        command.validate()?;
        let params = serde_json::to_value(command).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Task turn control could not be encoded",
            )
        })?;
        tokio::time::timeout(
            super::RPC_DEADLINE + super::STOP_GRACE,
            endpoint.call_task_effect(scope, &scope.op_id, "task.turn_control", params),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Task turn control reply expired. Read the original operation.",
            )
        })??;
        Ok(())
    }

    pub(crate) async fn read_task_turn_journal(
        &self,
        admission: &TaskTurnAdmission,
    ) -> Result<Option<TaskTurnControlReceipt>> {
        let correction = self
            .state
            .store
            .lock()
            .await
            .task_correction_readback(admission)?;
        let runtime = correction
            .as_ref()
            .map_or(&admission.runtime, |receipt| receipt.runtime());
        let Some(journal) =
            open_runtime_journal(&self.state.data_root, runtime.into(), false).await?
        else {
            return Ok(None);
        };
        let native_id = admission.receipt.native_id();
        let original = &admission.receipt.scope;
        for (_, _, batch) in journal.pending().await? {
            let eliot_plugin::peer::journal::Batch::Task(batch) = batch else {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task Runtime journal contains an unrelated source",
                ));
            };
            if let Some(correction) = &correction {
                if let Some(turn_id) = correction.read_batch(&batch)? {
                    let mut receipt = admission.receipt.clone();
                    receipt.turn_id = turn_id;
                    receipt.state = eliot_core::api::TaskTurnControlState::Applied;
                    return Ok(Some(receipt));
                }
                continue;
            }
            if batch.scope.execution_scope() == original.execution_scope()
                && batch.scope.rev == original.rev
                && let Some(event) = batch
                    .events
                    .iter()
                    .find(|event| event.kind == "turn.notice" && event.native_id == native_id)
            {
                return admission.decode_source_receipt(&event.data).map(Some);
            }
        }
        Ok(None)
    }

    pub(crate) async fn check_task_effort(&self, scope: &CommandScope, effort: &str) -> Result<()> {
        let binding = serde_json::json!({"scope": scope, "effort": effort});
        let proof = self
            .retained_task_plugin(scope)?
            .call(
                "task.check_effort",
                binding.clone(),
                Instant::now() + Duration::from_secs(30),
            )
            .await?;
        if proof != binding {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Task effort check did not confirm the original scope and effort",
            ));
        }
        Ok(())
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

    async fn issue_task_credential(&self, scope: &CommandScope) -> Result<String> {
        let credential = format!("{}{}", Ulid::generate(), Ulid::generate());
        let digest = eliot_core::api::inference::sha256_hex(credential.as_bytes());
        self.state
            .store
            .lock()
            .await
            .bind_task_credential(scope, &digest)?;
        self.state.secrets.lock_recover().insert(credential.clone());
        Ok(credential)
    }

    /// Issue the Runtime's Stop hook secret. The harness passes it only to
    /// native hook processes; agent tools hold the Attempt credential but not
    /// this secret, so they cannot decide a Stop execution.
    fn issue_task_stop_secret(&self, scope: &CommandScope) -> Result<String> {
        let secret = crate::common::task_stop_secret(&self.state.owner_token, scope)?;
        self.state.secrets.lock_recover().insert(secret.clone());
        Ok(secret)
    }

    /// Read back the native revision after an uncertain revision update.
    pub(crate) async fn read_task_revision(
        &self,
        request: &TaskRevisionChangedParams,
    ) -> Result<Option<TaskRevisionAck>> {
        request.validate()?;
        let client = self.retained_task_plugin(&request.scope)?;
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

    /// Send the frozen Task input through its original Runtime operation.
    pub(crate) async fn send_task_input(
        &self,
        op_id: &str,
        request: &TaskAttemptInitialSendParams,
    ) -> Result<String> {
        const METHOD: &str = "task.initial_send";
        crate::platform::assert_turn_power();
        let scope = &request.scope;
        request.validate()?;
        if request
            .corrections
            .as_ref()
            .is_some_and(|input| input.operation_id != op_id)
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task correction names another input operation",
            ));
        }
        let (client, runtime) = self.task_input_runtime(scope)?;
        let params = serde_json::to_value(request).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Task input params could not be encoded",
            )
        })?;
        let deadline = Instant::now() + Duration::from_secs(90);
        let result = tokio::time::timeout_at(deadline, async {
            client
                .begin_task_effect(scope, op_id, METHOD, &params)
                .await?;
            // An edit or revoke can win while the effect journal is being synced.
            {
                let store = self.state.store.lock().await;
                current_task_input_context(&store, scope, &runtime, false)?;
            }
            client.call(METHOD, params, deadline).await
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unknown, "Task input deadline elapsed"))?;
        if result
            .as_ref()
            .is_err_and(eliot_core::api::harness::is_codex_account_fence)
        {
            let mut store = self.state.store.lock().await;
            current_task_input_context(&store, scope, &runtime, false)?;
            let events = store.hold_task_provider_auth(scope, now_ms())?;
            self.state.bus.publish(&events);
        }
        let value = result?;
        value
            .get("turn_id")
            .and_then(Value::as_str)
            .filter(|turn_id| !turn_id.trim().is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Task input omitted its exact turn ID",
                )
            })
    }

    /// Compose context under the same Store lock used to freeze the input.
    pub(crate) fn prepare_task_input_context(
        &self,
        store: &Store,
        scope: &CommandScope,
        text: &str,
        revised_card: Option<&str>,
    ) -> Result<String> {
        let (client, runtime) = self.task_input_runtime(scope)?;
        let (scope, definition, role) = current_task_input_context(store, scope, &runtime, true)?;
        let policy = SecretPolicy::new(
            self.state
                .secrets
                .lock_recover()
                .iter()
                .chain(client.source_credentials.iter()),
        );
        let mut text = text.to_owned();
        if role == AttemptRole::Executor && definition.kind == TaskKind::Report {
            text.push_str(REPORT_SUBMISSION_GUIDANCE);
        }
        if let Some(card) = revised_card {
            text.push_str("\n\n");
            text.push_str(&policy.redact_text(card));
        } else {
            let evidence = store.task_result(&scope.task)?;
            text.push_str(&crate::work_truth::render_task_input_context(
                &scope,
                &definition,
                evidence.as_ref(),
                &policy,
            )?);
        }
        Ok(text)
    }

    fn task_input_runtime(
        &self,
        scope: &CommandScope,
    ) -> Result<(PluginEndpoint, ProcessIdentity)> {
        self.state
            .running
            .lock_recover()
            .task(&scope.execution_scope())
            .map(|entry| (entry.endpoint.clone(), entry.identity.clone()))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task input Runtime is no longer attached",
                )
            })
    }

    pub(crate) async fn dispatch_task_detector_steer(
        &self,
        steer: &TaskDetectorSteer,
        disk_blocker: Option<String>,
    ) -> Result<()> {
        let (outcome, turn_id) = if steer.state == TaskDispatchState::Planned {
            let input = {
                let mut store = self.state.store.lock().await;
                let text = self.prepare_task_input_context(
                    &store,
                    &steer.scope,
                    "Swarm observed 15 finished turns with unchanged work and check evidence. Reassess your approach and take a concrete next step toward the Task criteria.",
                    None,
                );
                // Store can still supersede a stale steer if no context was renderable.
                let change =
                    store.begin_task_detector_steer(steer, text, disk_blocker, now_ms())?;
                self.state.bus.publish(&change.events);
                change.value
            };
            let Some(input) = input else { return Ok(()) };
            match self.send_task_input(&steer.op_id, &input).await {
                Ok(turn_id) => (TaskDispatchState::Applied, Some(turn_id)),
                Err(error) if error.code == ErrorCode::NativeNotDispatched => {
                    (TaskDispatchState::Refused, None)
                }
                Err(_) => (TaskDispatchState::Unknown, None),
            }
        } else if self
            .prove_task_detector_steer_unsent(steer)
            .await
            .unwrap_or(false)
        {
            (TaskDispatchState::Refused, None)
        } else {
            match self
                .read_task_detector_steer(&steer.scope, &steer.op_id, &steer.previous_turn_id)
                .await
            {
                Ok(Some(turn_id)) => (TaskDispatchState::Applied, Some(turn_id)),
                _ => (TaskDispatchState::Unknown, None),
            }
        };
        let mut store = self.state.store.lock().await;
        let events =
            store.settle_task_detector_steer(steer, outcome, turn_id.as_deref(), now_ms())?;
        self.state.bus.publish(&events);
        Ok(())
    }

    async fn prove_task_detector_steer_unsent(
        &self,
        steer: &eliot_store::TaskDetectorSteer,
    ) -> Result<bool> {
        let Some(runtime) = steer
            .runtime
            .as_ref()
            .filter(|runtime| runtime.execution_scope() == steer.scope.execution_scope())
        else {
            return Ok(false);
        };
        self.prove_task_input_unsent(runtime, &steer.op_id).await
    }

    async fn prove_task_input_unsent(
        &self,
        runtime: &CommandScope,
        operation: &str,
    ) -> Result<bool> {
        let Some(journal) =
            open_runtime_journal(&self.state.data_root, runtime.into(), false).await?
        else {
            return Ok(false);
        };
        journal
            .proves_unsent_task_input(runtime.op_id.clone(), operation.to_owned())
            .await
    }

    pub(crate) async fn settle_unsent_task_revision(
        &self,
        runtime: &CommandScope,
        exited: bool,
    ) -> Result<bool> {
        let pending = self
            .state
            .store
            .lock()
            .await
            .pending_task_revision_input(runtime)?;
        let Some((scope, operation)) = pending else {
            return Ok(false);
        };
        if !self.prove_task_input_unsent(runtime, &operation).await? {
            return Ok(false);
        }
        self.state
            .store
            .lock()
            .await
            .settle_unsent_task_revision_input(runtime, &scope, &operation, exited, now_ms())
    }

    /// Read back a detector steer without reissuing its native effect.
    async fn read_task_detector_steer(
        &self,
        scope: &CommandScope,
        op_id: &str,
        previous_turn_id: &str,
    ) -> Result<Option<String>> {
        scope.validate()?;
        if op_id.trim().is_empty()
            || previous_turn_id.trim().is_empty()
            || op_id.contains('\0')
            || previous_turn_id.contains('\0')
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Task detector steer readback key is invalid",
            ));
        }
        if let Some(turn) = self
            .state
            .store
            .lock()
            .await
            .applied_task_correction_turn(scope, op_id)?
        {
            return Ok(Some(turn));
        }
        let client = self.retained_task_plugin(scope)?;
        let value = client
            .call(
                "task.initial_readback",
                serde_json::json!({
                    "scope": scope,
                    "op_id": op_id,
                    "previous_turn_id": previous_turn_id,
                }),
                Instant::now() + Duration::from_secs(90),
            )
            .await?;
        if value.is_null() {
            return Ok(None);
        }
        value
            .get("turn_id")
            .and_then(Value::as_str)
            .filter(|turn_id| !turn_id.trim().is_empty())
            .map(|turn_id| Some(turn_id.to_owned()))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Task detector steer readback omitted its exact turn ID",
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
        let client = match self.task_plugin(scope) {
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
        mut request: TaskAttemptRuntime,
    ) -> std::result::Result<TaskRuntimeReceipt, Box<TaskRuntimeError>> {
        crate::platform::assert_turn_power();
        let mut receipt = TaskRuntimeReceipt {
            scope: request.scope.clone(),
            process: None,
            pre_native_auth_exit: None,
            exit_code: None,
            native_session: if request.external_adoption {
                None
            } else {
                request.resume_session.clone()
            },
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
            if crate::adhoc::uses_qualified_executable(harness) {
                crate::adhoc::verify_qualified_executable(
                    &request.executable,
                    std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
                )
                .await?;
            }
            let built = build_process_environment(&request.profile)?;
            let mut supplied: Map<String, Value> = request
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
            prepare_target_path(&mut supplied, Some(harness))?;
            let binding = eliot_plugin::peer::journal::Binding::from(&request.scope);
            let runtime_temp =
                crate::update_backup::prepare_runtime_temp(&self.state.data_root, &binding)?;
            crate::update_backup::apply_runtime_temp_environment(
                &mut supplied,
                runtime_temp.as_deref(),
            );
            // Cargo creates target/ in the current Task Workspace by default.
            // Keep rebuildable outputs with this Attempt's owned Runtime temp
            // unless its approved profile selected an explicit target.
            if let Some(temp) = runtime_temp.as_deref()
                && !supplied
                    .keys()
                    .any(|name| name.eq_ignore_ascii_case("CARGO_TARGET_DIR"))
            {
                let target = PathBuf::from(temp).join("cargo-target");
                let target = target.to_str().ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "Task Cargo target path is not Unicode")
                })?;
                supplied.insert(
                    "CARGO_TARGET_DIR".to_owned(),
                    Value::String(target.to_owned()),
                );
            }
            request.target_environment = Value::Object(supplied);
            self.start_task_process(&request, &mut receipt, runtime_temp.as_deref())
                .await
        }
        .await;
        match result {
            Ok(()) => {
                receipt.state = TaskRuntimeState::Ready;
                Ok(receipt)
            }
            Err(error) => {
                if let Some(harness) = pre_native_auth_refusal(&error)
                    .filter(|harness| *harness == request.qualification.target.harness)
                    && let Some(identity) = receipt.process.clone()
                {
                    let auth_exit = async {
                        let intent = {
                            let store = self.state.store.lock().await;
                            store.task_runtime_intent(&request.scope)?
                        }
                        .ok_or_else(|| {
                            Error::new(ErrorCode::NotFound, "Task start intent was not found")
                        })?;
                        let exit_code = self
                            .prove_task_plugin_exit(
                                &request.scope,
                                &intent.custody_namespace,
                                &identity,
                                #[cfg(windows)]
                                self.detached_runtime_enabled(harness)
                                    .then_some(&request.scope),
                            )
                            .await?;
                        self.recover_task_pending_source(
                            &request.scope,
                            Some(&request.scope),
                            &identity,
                        )
                        .await?;
                        Ok::<_, Error>((exit_code, now_ms()))
                    }
                    .await;
                    match auth_exit {
                        Ok((exit_code, observed_at_ms)) => {
                            self.retire_task_plugin(&request.scope, &identity);
                            receipt.process = None;
                            receipt.pre_native_auth_exit =
                                Some((identity, observed_at_ms, harness.to_owned()));
                            receipt.exit_code = exit_code;
                        }
                        Err(cleanup_error) => {
                            crate::logging::record(
                                &SecretPolicy::new(std::iter::once(&self.state.owner_token)),
                                "task.auth_refusal_cleanup",
                                &[("task_id", &request.scope.task)],
                                Some(&cleanup_error),
                            );
                        }
                    }
                }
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
                let error = if let Some(endpoint) = self.task_plugin(&request.scope) {
                    diagnose_error(error, &endpoint.stderr, &endpoint.source_credentials)
                } else {
                    error
                };
                Err(Box::new(TaskRuntimeError { error, receipt }))
            }
        }
    }

    async fn start_task_process(
        &self,
        request: &TaskAttemptRuntime,
        receipt: &mut TaskRuntimeReceipt,
        runtime_temp: Option<&str>,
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
        if self.task_plugin(&request.scope).is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Task Attempt already has an owned plugin",
            ));
        }
        let key = super::AgentKey {
            id: scope_key.clone(),
            generation,
        };
        let (instance_dir, credential) = self.create_instance_dir(&key)?;
        let journal = open_runtime_journal(&self.state.data_root, (&request.scope).into(), true)
            .await?
            .expect("creating a journal returns a writer");
        let harness = request.qualification.target.harness.as_str();
        let command = self.plugin_command(harness, &request.workspace, true, runtime_temp)?;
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
        if crate::adhoc::uses_qualified_executable(harness) {
            crate::adhoc::verify_qualified_executable(
                &request.executable,
                std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
            )
            .await?;
        }
        let _prepared_mcp = if let Some(layout) =
            eliot_core::api::HarnessCapabilities::of(harness).prepared_mcp_config
        {
            match mcp_sources::prepare(
                layout,
                &request.profile,
                Some(&request.workspace),
                &request.target_environment,
                &instance_dir,
            ) {
                Ok(config) => config,
                Err(error) => {
                    super::remove_empty_instance_dir(&instance_dir);
                    return Err(error.with_code(ErrorCode::NativeNotDispatched));
                }
            }
        } else {
            None
        };
        let attempt_credential = self.issue_task_credential(&request.scope).await?;
        let stop_secret = self.issue_task_stop_secret(&request.scope)?;
        let startup = self.state.startup_gate.lock().await;
        if self
            .state
            .startup_closed
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            super::remove_empty_instance_dir(&instance_dir);
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Task Runtime startup is closed",
            ));
        }
        let starting = self
            .start_plugin_process(
                command,
                &namespace,
                &scope_key,
                generation,
                harness,
                (&request.scope).into(),
            )
            .await
            .map_err(|spawn_error| match spawn_error {
                crate::platform::custody::AgentSpawnError::NotSpawned(error)
                | crate::platform::custody::AgentSpawnError::ProgramUnrunnable(error) => {
                    error.with_code(ErrorCode::NativeNotDispatched)
                }
                crate::platform::custody::AgentSpawnError::Uncertain(error) => {
                    error.with_code(ErrorCode::Unknown)
                }
            })?;
        let identity = starting.identity()?;
        receipt.process = Some(identity.clone());
        self.state.store.lock().await.record_task_runtime_process(
            &request.scope,
            &identity,
            now_ms(),
        )?;
        drop(startup);
        self.state
            .store
            .lock()
            .await
            .open_task_source(&request.scope)?;

        let credential = starting.source_credential(credential);
        let crash_nonce = format!("{}{}", Ulid::generate(), Ulid::generate());
        let (command, connection, stderr) = starting
            .attach(&self.state.agent_custodies, &scope_key, &crash_nonce)
            .await?;
        let source_credentials = source_secret_snapshot(
            &request.profile,
            &request.target_environment,
            vec![
                self.state.owner_token.clone(),
                credential.clone(),
                attempt_credential.clone(),
            ],
        );
        let capture = eliot_plugin::spawn_plugin_stderr(
            stderr,
            Arc::new(SecretPolicy::new(source_credentials.iter())),
            |_| {},
            format!(
                "{} {crash_nonce} {} ",
                crate::crash::PLUGIN_CRASH_LINE,
                identity.pid
            ),
        );
        let client = self.install_task_plugin(
            &request.scope,
            TaskPluginAttachment {
                live_edits: false,
                command,
                connection,
                capture,
                identity,
                instance_dir: instance_dir.clone(),
                journal,
                source_credentials,
                credential: credential.clone(),
            },
        )?;
        let manifest = client
            .call(
                "initialize",
                serde_json::json!({
                    "protocol": eliot_plugin::protocol::PLUGIN_PROTOCOL,
                    "protocol_range": eliot_plugin::protocol::PLUGIN_PROTOCOL_RANGE,
                    "credential": credential,
                    "instance_dir": instance_dir.to_string_lossy(),
                    "store_root": self.state.data_root.join("plugins").to_string_lossy(),
                    "config": {}
                }),
                Instant::now() + Duration::from_secs(30),
            )
            .await?;
        let manifest = super::compatible_manifest(manifest, harness)?;
        if let Some(RunningPlugin::Task(entry)) = self
            .state
            .running
            .lock_recover()
            .0
            .get_mut(&request.scope.execution_scope())
        {
            entry.live_edits = manifest.features.task_live_edits;
        }
        let start_params = TaskAttemptStartParams {
            scope: request.scope.clone(),
            deadlines: request.deadlines,
            profile: request.profile.clone(),
            workspace: request.workspace.to_string_lossy().into_owned(),
            target_environment: request.target_environment.clone(),
            task_credential: attempt_credential,
            task_stop_secret: stop_secret,
            task_data_root: self.state.data_root.to_string_lossy().into_owned(),
            task_data_scope: eliot_client::identity_data_scope(&self.state.data_root),
            native_session: request.resume_session.clone(),
            task_hook_surface: request.qualification.task_hook_surface(),
            task_hook_config: request.qualification.task_hook_config,
            external_adoption: request.external_adoption,
            retained_adopted_workspace: request.retained_adopted_workspace,
        };
        let native = self
            .retained_task_plugin(&request.scope)?
            .call_task_effect(
                &request.scope,
                &request.scope.op_id,
                "task.start",
                serde_json::to_value(start_params).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task plugin start params could not be encoded",
                    )
                })?,
            )
            .await;
        let native_session = match native {
            Ok(native) => TaskNativeSession {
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
            },
            Err(error) if pre_native_auth_refusal(&error).is_some() => return Err(error),
            Err(error) => match self.read_live_task_start(&request.scope).await {
                Ok(Some(session)) => session,
                _ => return Err(error.with_code(ErrorCode::Unknown)),
            },
        };
        native_session.validate()?;
        if (request.external_adoption || request.retained_adopted_workspace)
            && request.resume_session.as_ref() != Some(&native_session)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task adoption returned a different native session",
            ));
        }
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

        let send = {
            let mut store = self.state.store.lock().await;
            let text = if request.resume_session.is_some() {
                self.prepare_task_input_context(
                    &store,
                    &request.scope,
                    &request.initial_input,
                    None,
                )
            } else if intent.attempt.role == AttemptRole::Executor {
                store
                    .task_definition(&request.scope.task)
                    .map(|(_, definition)| {
                        let mut text = request.initial_input.clone();
                        if definition.kind == TaskKind::Report {
                            text.push_str(REPORT_SUBMISSION_GUIDANCE);
                        }
                        text
                    })
            } else {
                Ok(request.initial_input.clone())
            };
            store.begin_task_initial_turn(
                &request.scope,
                &request.initial_turn_op_id,
                text,
                now_ms(),
            )?
        };
        let Some((turn_op_id, send)) = send else {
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
                "Task initial turn was not admitted",
            ));
        };
        let turn = self.send_task_input(&turn_op_id, &send).await;
        let turn = match turn {
            Ok(turn) => turn,
            Err(error) if eliot_core::api::harness::is_codex_account_fence(&error) => {
                return Err(error);
            }
            Err(error) => {
                let not_dispatched = error.code == ErrorCode::NativeNotDispatched;
                if not_dispatched {
                    self.state.store.lock().await.note_task_turn_send_failure(
                        &send,
                        &turn_op_id,
                        true,
                        now_ms(),
                    )?;
                }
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
                if !not_dispatched {
                    let _ = self.state.store.lock().await.note_task_turn_send_failure(
                        &send,
                        &turn_op_id,
                        false,
                        now_ms(),
                    );
                }
                return Err(if not_dispatched {
                    error
                } else {
                    error.with_code(ErrorCode::Unknown)
                });
            }
        };
        let turn_id = turn;
        let change = self.state.store.lock().await.record_task_turn(
            &request.scope,
            &turn_op_id,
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
    /// Return custody proof for the controller to settle after Workspace capture.
    pub(crate) async fn stop_task(
        &self,
        scope: CommandScope,
    ) -> std::result::Result<(TaskRuntimeReceipt, eliot_store::TaskStopProof), Box<TaskRuntimeError>>
    {
        let mut receipt = TaskRuntimeReceipt {
            scope: scope.clone(),
            process: None,
            pre_native_auth_exit: None,
            exit_code: None,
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
            #[cfg(windows)]
            self.require_local_task_custody(&intent.custody_namespace)
                .await?;
            receipt.native_session = task_native_session(&intent.native_scope, &intent.native_ref)?;
            receipt.process = intent.process_identity;
            let proof = if let Some(proof) = intent.workspace.and_then(|work| work.stop_proof) {
                // A parked Attempt can already have closed custody from a different stop operation.
                proof
            } else if let Some(identity) = &receipt.process {
                if !intent.custody_namespace.trim().is_empty() {
                    self.request_task_shutdown(&scope, identity).await?;
                }
                #[cfg(windows)]
                let original_start =
                    if self.detached_runtime_enabled(&intent.attempt.route_binding.harness) {
                        self.state.store.lock().await.task_source_runtime(&scope)?
                    } else {
                        None
                    };
                let exit_code = self
                    .prove_task_plugin_exit(
                        &scope,
                        &intent.custody_namespace,
                        identity,
                        #[cfg(windows)]
                        original_start.as_ref(),
                    )
                    .await?;
                let runtime = self.state.store.lock().await.task_source_runtime(&scope)?;
                self.recover_task_pending_source(&scope, runtime.as_ref(), identity)
                    .await?;
                eliot_store::TaskStopProof::ProcessExited {
                    identity: identity.clone(),
                    exit_code,
                    observed_at_ms: now_ms(),
                }
            } else {
                eliot_store::TaskStopProof::ConfirmedAbsent {
                    observed_at_ms: now_ms(),
                }
            };
            if let eliot_store::TaskStopProof::ProcessExited { exit_code, .. } = &proof {
                receipt.exit_code = *exit_code;
            }
            receipt.state = TaskRuntimeState::Stopped;
            Ok(proof)
        }
        .await;
        match result {
            Ok(proof) => Ok((receipt, proof)),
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

    async fn request_task_shutdown(
        &self,
        scope: &CommandScope,
        identity: &ProcessIdentity,
    ) -> Result<()> {
        let owner = scope.execution_scope();
        let owned = self.state.running.lock_recover().task(&owner).map(|entry| {
            (
                Arc::clone(&entry.process),
                entry.endpoint.clone(),
                entry.identity.clone(),
            )
        });
        let Some((process, endpoint, retained_identity)) = owned else {
            return Ok(());
        };
        if &retained_identity != identity {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task shutdown named a different Runtime process",
            ));
        }
        if endpoint.client.reader_closed() {
            return Ok(());
        }

        // The Store committed this stop before dispatch. Keep source intake
        // open for terminal facts while Codex interrupts and drains its turn.
        let shutdown = endpoint
            .call(
                "shutdown",
                serde_json::to_value(scope).map_err(|_| {
                    Error::new(ErrorCode::Internal, "Task Stop scope could not be encoded")
                })?,
                Instant::now() + super::RPC_DEADLINE * 2 + super::STOP_GRACE,
            )
            .await
            .and_then(super::validate_shutdown);
        let mut process = process.lock().await;
        process.observe_exit(&owner, &endpoint).await;
        let failure = shutdown.err().or_else(|| {
            (!process.family_closed).then(|| {
                Error::new(
                    ErrorCode::Timeout,
                    "Task plugin family did not exit after shutdown acknowledgement",
                )
            })
        });
        if let Some(error) = failure {
            crate::logging::record(
                &SecretPolicy::new(endpoint.source_credentials.iter()),
                "task.plugin_shutdown",
                &[("context_id", &scope.task), ("attempt", &scope.attempt_id)],
                Some(&error),
            );
        }
        Ok(())
    }

    /// Restart readback is intentionally separate from Task state settlement;
    /// Router commits its `RecoveryEvidence` with the Store reducer.
    fn install_task_plugin(
        &self,
        scope: &CommandScope,
        attachment: TaskPluginAttachment,
    ) -> Result<super::PluginClient> {
        let TaskPluginAttachment {
            live_edits,
            command,
            connection,
            capture,
            identity,
            instance_dir,
            journal,
            source_credentials,
            credential,
        } = attachment;
        let client = connection.client();
        let progress_observer = command.observer();
        let endpoint = PluginEndpoint {
            client: client.clone(),
            journal,
            stderr: capture.view(),
            source_credentials: Arc::clone(&source_credentials),
        };
        let (drained, source_drained) = tokio::sync::watch::channel(false);
        let process = Arc::new(Mutex::new(TaskPluginProcess {
            child: command,
            stderr: Some(capture),
            exit: None,
            family_closed: false,
            source_drained,
        }));
        let owner = scope.execution_scope();
        {
            use std::collections::hash_map::Entry;
            let mut running = self.state.running.lock_recover();
            match running.0.entry(owner.clone()) {
                Entry::Vacant(slot) => {
                    slot.insert(RunningPlugin::Task(TaskPluginEntry {
                        endpoint: endpoint.clone(),
                        live_edits,
                        process: Arc::clone(&process),
                        identity: identity.clone(),
                        instance_dir: instance_dir.clone(),
                    }));
                }
                Entry::Occupied(_) => {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "Task Attempt already has an owned plugin",
                    ));
                }
            }
        }
        match progress_observer {
            Ok(observer) => self.state.monitoring.attach_task_progress(scope, observer),
            Err(error) => crate::logging::record(
                &eliot_core::SecretPolicy::new(source_credentials.iter()),
                "task.progress_observation_unavailable",
                &[("context_id", &scope.task)],
                Some(&error),
            ),
        }
        let process = Arc::downgrade(&process);
        tokio::spawn(super::source_intake::serve_plugin_requests(
            connection,
            super::source_intake::TaskEventSource {
                store: self.state.store.clone(),
                bus: self.state.bus.clone(),
                source_credentials,
                state: Arc::downgrade(&self.state),
                runtime: scope.clone(),
                expected_credential: credential.clone(),
                journal: endpoint.journal.clone(),
                drained,
            },
        ));
        let state = Arc::downgrade(&self.state);
        let runtime = scope.clone();
        tokio::spawn(async move {
            endpoint.client.wait_closed().await;
            let (Some(process), Some(state)) = (process.upgrade(), state.upgrade()) else {
                return;
            };
            let closed = {
                let mut process = process.lock().await;
                process.observe_exit(&owner, &endpoint).await;
                process.family_closed
            };
            if !closed {
                return;
            }
            let result = {
                let mut store = state.store.lock().await;
                defer_exited_task_runtime(&mut store, &runtime, &identity)
            };
            match result {
                Ok(events) => state.bus.publish(&events),
                Err(error) => crate::logging::record(
                    &SecretPolicy::new(endpoint.source_credentials.iter()),
                    "task.plugin_exit_recovery",
                    &[
                        ("context_id", &runtime.task),
                        ("attempt", &runtime.attempt_id),
                    ],
                    Some(&error),
                ),
            }
        });
        Ok(client)
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(crate) async fn adopt_task_runtime(
        &self,
        intent: &eliot_store::TaskRuntimeIntent,
        readback: &CommandScope,
    ) -> Result<Option<Vec<eliot_core::Event>>> {
        use eliot_plugin::peer::journal::Binding;
        let harness = &intent.attempt.route_binding.harness;
        if !self.detached_runtime_enabled(harness) {
            return Ok(None);
        }
        #[cfg(windows)]
        self.require_local_task_custody(&intent.custody_namespace)
            .await?;
        let identity = intent.process_identity.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessCustodyUnrecorded,
                "Task Runtime has no committed process birth identity",
            )
        })?;
        let scope = &intent.scope;
        let key = task_scope_key(scope);
        let binding = Binding::from(scope);
        let attached = self
            .state
            .running
            .lock_recover()
            .task(&scope.execution_scope())
            .map(|entry| {
                (
                    entry.identity.clone(),
                    Arc::clone(&entry.process),
                    entry.endpoint.client.clone(),
                )
            });
        if let Some((recorded, process, client)) = attached {
            if recorded != identity || !process.lock().await.child.is_detached_runtime() {
                return Ok(None);
            }
            let value = super::read_runtime_start(&client, &binding).await?;
            let session = task_session_readback(&value, harness)?;
            let change = self.state.store.lock().await.settle_task_start_adoption(
                scope,
                readback,
                &identity,
                &session,
                now_ms(),
            )?;
            return Ok(change.value.then_some(change.events));
        }
        let bootstrap = self.runtime_bootstrap(
            binding.clone(),
            &intent.custody_namespace,
            &key,
            scope.r#gen,
            #[cfg(windows)]
            identity.host_boot_id.clone(),
        )?;
        #[cfg(target_os = "linux")]
        if !super::is_retained_runtime(&identity)? {
            return Ok(None);
        }
        #[cfg(windows)]
        let (stream, process) = bootstrap.attach(&identity, false).await?;
        #[cfg(target_os = "linux")]
        let stream = super::runtime_platform::attach(&bootstrap, &identity, false).await?;
        let (reader, writer) = tokio::io::split(stream);
        let connection = super::PluginConnection::new(reader, writer);
        let value = super::read_runtime_start(&connection.client(), &binding).await?;
        let session = task_session_readback(&value, harness)?;
        let journal = open_runtime_journal(&self.state.data_root, binding, false)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task Runtime has no retained journal for the original start",
                )
            })?;
        let instance = value["instance_dir"].as_str().ok_or_else(|| {
            Error::new(
                ErrorCode::ScopeMismatch,
                "Task Runtime has no retained instance directory",
            )
        })?;
        let instance_dir = self.canonical_plugin_instance_dir(std::path::Path::new(instance))?;
        let credential = bootstrap.source_credential();
        #[cfg(windows)]
        let command = crate::platform::OwnedChild::detached_runtime(process, bootstrap.job_name);
        #[cfg(target_os = "linux")]
        let command =
            crate::platform::OwnedChild::detached_runtime(identity.clone(), bootstrap.job_name)?;
        let command = self
            .state
            .agent_custodies
            .register(&key, command)
            .map_err(crate::platform::custody::AgentSpawnError::into_error)?;
        let adopted = self.state.store.lock().await.settle_task_start_adoption(
            scope,
            readback,
            &identity,
            &session,
            now_ms(),
        )?;
        if !adopted.value {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task Runtime does not match its committed start and current Attempt",
            ));
        }
        let source_credentials: Arc<[String]> =
            vec![self.state.owner_token.clone(), credential.clone()].into();
        let capture = eliot_plugin::spawn_stderr(
            tokio::io::empty(),
            Arc::new(SecretPolicy::new(source_credentials.iter())),
        );
        self.install_task_plugin(
            scope,
            TaskPluginAttachment {
                live_edits: value["manifest"]["features"]["task_live_edits"] == true,
                command,
                connection,
                capture,
                identity,
                instance_dir,
                journal,
                source_credentials,
                credential,
            },
        )?;
        Ok(Some(adopted.events))
    }

    pub(crate) async fn recover_task_custody(
        &self,
        intent: &eliot_store::TaskRuntimeIntent,
        original_start: &CommandScope,
    ) -> Result<TaskRuntimeReceipt> {
        if intent.scope.execution_scope() != original_start.execution_scope() {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task custody readback named another start scope",
            ));
        }
        let mut receipt = TaskRuntimeReceipt {
            scope: intent.scope.clone(),
            process: intent.process_identity.clone(),
            pre_native_auth_exit: None,
            exit_code: None,
            native_session: None,
            first_turn_id: intent.turn_id.clone(),
            state: TaskRuntimeState::Unknown,
        };
        let Some(identity) = &intent.process_identity else {
            return Ok(receipt);
        };
        let recovered = async {
            receipt.exit_code = self
                .prove_task_plugin_exit(
                    &intent.scope,
                    &intent.custody_namespace,
                    identity,
                    #[cfg(windows)]
                    self.detached_runtime_enabled(&intent.attempt.route_binding.harness)
                        .then_some(original_start),
                )
                .await?;
            receipt.native_session = task_native_session(&intent.native_scope, &intent.native_ref)?;
            self.recover_task_pending_source(&intent.scope, Some(original_start), identity)
                .await
        }
        .await;
        #[cfg(windows)]
        let detached = self.detached_runtime_enabled(&intent.attempt.route_binding.harness);
        #[cfg(target_os = "linux")]
        let detached = !matches!(super::is_retained_runtime(identity), Ok(false));
        #[cfg(any(windows, target_os = "linux"))]
        if let Err(error) = &recovered
            && error.code != ErrorCode::ProcessCustodyForeign
            && detached
        {
            self.report_runtime_custody(&intent.scope.execution_scope(), identity, error)
                .await?;
        }
        recovered?;
        receipt.state = TaskRuntimeState::Stopped;
        Ok(receipt)
    }

    async fn recover_task_pending_source(
        &self,
        scope: &CommandScope,
        runtime: Option<&CommandScope>,
        exited: &ProcessIdentity,
    ) -> Result<()> {
        let Some(runtime) = runtime else {
            return self
                .prove_task_terminal_or_readback(scope, None, exited)
                .await;
        };
        let secrets: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
        // A legacy Runtime can still have one fact batch staged by the old writer.
        let legacy_path = self
            .state
            .data_root
            .join("plugins")
            .join(eliot_core::task_source_pending_name(&runtime.op_id));
        let path = legacy_path.clone();
        let legacy = tokio::task::spawn_blocking(move || read_pending_task_fact(&path))
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::PlatformIo,
                    "Task pending source read did not complete",
                )
            })??;
        let journal = open_runtime_journal(&self.state.data_root, runtime.into(), false).await?;
        // Family exit is already proven. A retained correction receipt can
        // settle the send and identify the exact turn for terminal proof.
        if let Some(batch) = legacy {
            let change =
                self.state
                    .store
                    .lock()
                    .await
                    .put_task_batch(runtime, batch, &secrets, now_ms())?;
            self.state.bus.publish(&change.events);
            if !matches!(
                tokio::task::spawn_blocking(move || std::fs::remove_file(legacy_path)).await,
                Ok(Ok(()))
            ) {
                return Err(Error::new(
                    ErrorCode::PlatformIo,
                    "Task recovered source receipt could not be cleared",
                ));
            }
        }
        if let Some(journal) = journal {
            for (frame, digest, batch) in journal.pending().await? {
                let eliot_plugin::peer::journal::Batch::Task(batch) = batch else {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task journal contains an unrelated source",
                    ));
                };
                let change = self.state.store.lock().await.put_task_batch(
                    runtime,
                    batch,
                    &secrets,
                    now_ms(),
                )?;
                self.state.bus.publish(&change.events);
                journal.ack(frame, digest, &change.value).await?;
            }
        }
        self.state.store.lock().await.sync_runtime_journal_wait(
            &runtime.execution_scope(),
            false,
            now_ms(),
        )?;
        self.settle_unsent_task_revision(runtime, true).await?;
        self.recover_task_detector_after_exit(scope, runtime, exited)
            .await?;
        self.prove_task_terminal_or_readback(scope, Some(runtime), exited)
            .await
    }

    async fn recover_task_detector_after_exit(
        &self,
        scope: &CommandScope,
        runtime: &CommandScope,
        exited: &ProcessIdentity,
    ) -> Result<()> {
        let (steer, target, committed_turn) = {
            let store = self.state.store.lock().await;
            let Some((steer, target)) =
                store.task_detector_readback_after_exit(scope, runtime, exited)?
            else {
                return Ok(());
            };
            let turn = store.applied_task_correction_turn(&steer.scope, &steer.op_id)?;
            (steer, target, turn)
        };
        let turn = match committed_turn {
            Some(turn) => Some(turn),
            None => {
                self.task_turn_evidence(&target, Some(&steer.op_id))
                    .await?
                    .matched_turn_id
            }
        };
        if let Some(turn) = turn {
            let events = self
                .state
                .store
                .lock()
                .await
                .record_task_detector_after_exit(scope, runtime, exited, &steer, &turn, now_ms())?;
            self.state.bus.publish(&events);
        }
        Ok(())
    }

    /// The caller has confirmed family exit and recovered any retained source.
    async fn prove_task_terminal_or_readback(
        &self,
        scope: &CommandScope,
        runtime: Option<&CommandScope>,
        exited: &ProcessIdentity,
    ) -> Result<()> {
        let (target, missing) = {
            let store = self.state.store.lock().await;
            match store.prove_task_stop_turn(scope) {
                Ok(()) => return Ok(()),
                Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => {
                    (store.task_terminal_readback(scope, runtime, exited)?, error)
                }
                Err(error) => return Err(error),
            }
        };
        let target = target.ok_or_else(|| missing.clone())?;
        let outcome = match self.task_turn_evidence(&target, None).await {
            Ok(evidence) => evidence.outcome,
            Err(error)
                if matches!(
                    error.code,
                    ErrorCode::Unavailable
                        | ErrorCode::Timeout
                        | ErrorCode::Cancelled
                        | ErrorCode::Unsupported
                ) =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        if outcome.is_none() && runtime.is_none() {
            return Err(missing);
        }
        if let Some(event) = self
            .state
            .store
            .lock()
            .await
            .record_task_terminal_after_exit(scope, exited, &target, outcome, now_ms())?
        {
            self.state.bus.publish(&[event]);
        }
        Ok(())
    }

    async fn prove_task_plugin_exit(
        &self,
        scope: &CommandScope,
        namespace: &str,
        identity: &ProcessIdentity,
        #[cfg(windows)] original_start: Option<&CommandScope>,
    ) -> Result<Option<i32>> {
        #[cfg(windows)]
        self.require_local_task_custody(namespace).await?;
        let owner = scope.execution_scope();
        #[cfg(target_os = "linux")]
        let detached = super::is_retained_runtime(identity)?;
        #[cfg(not(target_os = "linux"))]
        let detached = false;
        #[cfg(target_os = "linux")]
        if detached {
            self.terminate_detached_runtime(
                &owner,
                namespace,
                &task_scope_key(scope),
                scope.r#gen,
                identity,
            )
            .await?;
        }
        if namespace.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task stop has no recorded custody namespace",
            ));
        }
        let owned = self.state.running.lock_recover().task(&owner).map(|entry| {
            (
                Arc::clone(&entry.process),
                entry.endpoint.clone(),
                entry.identity.clone(),
            )
        });
        if let Some((process, endpoint, retained_identity)) = owned {
            if &retained_identity != identity {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Owned Task plugin does not match recorded custody",
                ));
            }
            let mut process = process.lock().await;
            if !process.family_closed {
                let termination = if detached {
                    Ok(())
                } else {
                    process.child.terminate()
                };
                process.observe_exit(&owner, &endpoint).await;
                if !process.family_closed {
                    termination?;
                    return Err(diagnose_error(
                        Error::new(
                            ErrorCode::ProcessCustodyUnproven,
                            "Task plugin process family exit has not been proved",
                        ),
                        &endpoint.stderr,
                        &endpoint.source_credentials,
                    ));
                }
            }
            let exit_code = process
                .exit
                .as_ref()
                .and_then(|exit| exit.exit_code)
                .and_then(|code| i32::try_from(code).ok());
            let drained = tokio::time::timeout(
                super::STOP_GRACE,
                process.source_drained.wait_for(|drained| *drained),
            )
            .await;
            if !matches!(drained, Ok(Ok(_))) {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task source reader did not drain",
                ));
            }
            return Ok(exit_code);
        }

        // The Linux detached path already checked its container namespace.
        if detached {
            return Ok(None);
        }
        #[cfg(windows)]
        if let Some(original_start) = original_start {
            self.terminate_detached_runtime(
                &owner,
                namespace,
                &task_scope_key(scope),
                scope.r#gen,
                identity,
                Some(original_start),
            )
            .await?;
            return Ok(None);
        }
        let scope_key = task_scope_key(scope);
        let generation = scope.r#gen;
        let namespace = namespace.to_owned();
        let identity = identity.clone();
        tokio::task::spawn_blocking(move || {
            platform::custody::terminate_recorded_task_custody(
                &namespace, &scope_key, generation, &identity,
            )
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unknown, "Task custody recovery task failed"))??;
        Ok(None)
    }

    #[cfg(windows)]
    async fn require_local_task_custody(&self, namespace: &str) -> Result<()> {
        let store = self.state.store.lock().await;
        platform::custody::require_local_namespace(&store, Some(namespace))
    }

    #[cfg(windows)]
    pub(crate) async fn force_task_runtime_root(
        &self,
        intent: &eliot_store::TaskRuntimeIntent,
    ) -> Result<bool> {
        let Some(identity) = &intent.process_identity else {
            return Ok(false);
        };
        self.require_local_task_custody(&intent.custody_namespace)
            .await?;
        if !self.detached_runtime_enabled(&intent.attempt.route_binding.harness) {
            return Ok(false);
        }
        self.terminate_detached_runtime(
            &intent.scope.execution_scope(),
            &intent.custody_namespace,
            &task_scope_key(&intent.scope),
            intent.scope.r#gen,
            identity,
            Some(&intent.scope),
        )
        .await?;
        Ok(true)
    }

    pub(crate) fn retire_task_plugin(&self, scope: &CommandScope, identity: &ProcessIdentity) {
        let owner = scope.execution_scope();
        let retired = {
            let mut running = self.state.running.lock_recover();
            if running
                .task(&owner)
                .is_none_or(|entry| &entry.identity != identity)
            {
                return;
            }
            running.0.remove(&owner)
        };
        if let Some(RunningPlugin::Task(entry)) = retired {
            self.state.monitoring.detach_task_progress(scope);
            super::remove_empty_instance_dir(&entry.instance_dir);
        }
    }
}

fn defer_exited_task_runtime(
    store: &mut Store,
    runtime: &CommandScope,
    identity: &ProcessIdentity,
) -> Result<Vec<eliot_core::Event>> {
    // A planned Stop owns its exit. Reconcile only an applied start still
    // bound to this process, through the controller's original-start readback.
    if !store.task_runtime_intent(runtime)?.is_some_and(|intent| {
        intent.dispatch_state == TaskDispatchState::Applied
            && intent.attempt.status == AttemptStatus::Running
            && intent.process_identity.as_ref() == Some(identity)
    }) {
        return Ok(Vec::new());
    }
    store.defer_task_runtime_intent(
        runtime,
        TaskIntentWork::RecoverStart,
        "The original Task Runtime exited",
        now_ms(),
    )
}

fn pre_native_auth_refusal(error: &Error) -> Option<&str> {
    if error.code != ErrorCode::AuthRequired {
        return None;
    }
    error
        .failure_where
        .as_deref()?
        .strip_prefix("plugin.")?
        .strip_suffix(".start.auth_list")
}

/// Stable opaque key used only by local process containment and Job naming.
/// It is never parsed as an Agent id and never written to the Agent table.
fn read_pending_task_fact(path: &std::path::Path) -> Result<Option<eliot_core::TaskSourceBatch>> {
    use std::io::{ErrorKind, Read};

    match std::fs::symlink_metadata(path.with_extension("staging")) {
        Ok(_) => {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task has an unfinished legacy source frame",
            ));
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(_) => {
            return Err(Error::new(
                ErrorCode::PlatformIo,
                "Task staged source receipt could not be inspected",
            ));
        }
    }

    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            return Err(Error::new(
                ErrorCode::PlatformIo,
                "Task pending source receipt could not be inspected",
            ));
        }
    };
    let limit = eliot_core::limits::MAX_SOURCE_BATCH_BYTES;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task pending source receipt is invalid",
        ));
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take((limit + 1) as u64).read_to_end(&mut bytes))
        .map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "Task pending source receipt could not be read",
            )
        })?;
    if bytes.len() > limit {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task pending source receipt exceeds its bound",
        ));
    }
    serde_json::from_slice(&bytes).map(Some).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task pending source receipt could not be decoded",
        )
    })
}

pub(crate) fn task_scope_key(scope: &CommandScope) -> String {
    format!("task-{}-{}", scope.task, scope.attempt_id)
}

#[cfg(any(windows, target_os = "linux"))]
fn task_session_readback(value: &Value, harness: &str) -> Result<TaskNativeSession> {
    if let Some(manifest) = value.get("manifest") {
        super::compatible_manifest(manifest.clone(), harness)?;
    } else {
        // Earlier Task Runtime readbacks omit the manifest and ran only v1.0.
        eliot_plugin::protocol::validate_plugin_protocol(eliot_plugin::protocol::PLUGIN_PROTOCOL)?;
    }
    Ok(TaskNativeSession {
        native_scope: value["native_scope"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        native_ref: value["native_ref"].as_str().unwrap_or_default().to_owned(),
    })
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

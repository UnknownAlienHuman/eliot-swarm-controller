//! TaskAttempt runtime boundary. It has its own immutable scope key and never
//! materializes an Agent row or Agent generation to reuse legacy dispatch.

use super::{
    PluginEndpoint, PluginHost, RunningPlugin, RuntimeEffect, TaskPluginEntry, TaskPluginProcess,
    TaskSourceReaderExit, build_process_environment, diagnose_error, mcp_sources,
    open_runtime_journal, prepare_target_path, source_secret_snapshot, task_scope_key,
};
use crate::common::{OrJsonError, now_ms};
use crate::platform;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::{
    AttemptRole, AttemptStatus, CommandScope, Error, ErrorCode, ProcessIdentity, Result,
    RuntimeDeadlines, SecretPolicy, TaskAttemptInitialSendParams, TaskAttemptStartParams,
    TaskNativeSession,
    api::{TaskDefinition, TaskKind, TaskTurnAction, TaskTurnControlReceipt},
};
use eliot_plugin::sync::LockExt;
use eliot_store::{TaskDetectorSteer, TaskDispatchState, TaskIntentKind, TaskTurnAdmission};
use serde_json::Value;
use std::{collections::hash_map::Entry, path::PathBuf, sync::Arc};
use tokio::sync::Mutex;
use ulid::Ulid;

const REPORT_SUBMISSION_GUIDANCE: &str = "\n\nSubmit the complete report required by the Task criteria in task.done text. Swarm saves that text as the report artifact. Include the findings and evidence themselves. A link, file path, or note that the report was sent elsewhere does not deliver the report.";

#[derive(Clone, Debug)]
pub(crate) struct TaskAttemptRuntime {
    /// Start/Resume operation id plus the frozen TaskAttempt fence.
    pub scope: CommandScope,
    pub role: AttemptRole,
    pub deadlines: RuntimeDeadlines,
    pub harness: String,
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
    /// The process family exited, but its original source cannot be drained.
    MissingJournalAfterExit,
}

#[derive(Clone, Debug)]
pub(crate) struct TaskRuntimeReceipt {
    pub scope: CommandScope,
    pub process: Option<ProcessIdentity>,
    // Process identity, observation time, exact instance drain evidence.
    pub pre_native_exit: Option<(ProcessIdentity, i64, bool)>,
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
    #[cfg(windows)]
    instance_bound: bool,
    retired_file: Option<(eliot_core::api::RetiredInstanceFile, String)>,
    journal: eliot_plugin::peer::journal::Journal,
    source_credentials: Arc<[String]>,
    credential: String,
}

impl PluginEndpoint {
    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        self.client
            .runtime_call(method, params)
            .await
            .map_err(|error| diagnose_error(error, &self.stderr, &self.source_credentials))
    }

    async fn dispatch(&self, effect: RuntimeEffect) -> Result<Value> {
        effect
            .dispatch(&self.client)
            .await
            .map_err(|error| diagnose_error(error, &self.stderr, &self.source_credentials))
    }

    async fn effect(
        &self,
        scope: &CommandScope,
        method: &'static str,
        params: Value,
    ) -> Result<Value> {
        let effect =
            RuntimeEffect::prepare(&self.journal, &scope.op_id, Some(scope.rev), method, params)
                .await?;
        self.dispatch(effect).await
    }
}

fn current_task_input_context(
    store: &impl crate::rpc_latency::StoreChecks,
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
            .read(|snapshot| snapshot.task_runtime_intent(scope))?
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
                serde_json::to_value(scope).or_json_error(
                    ErrorCode::Internal,
                    "Task input readiness scope could not be encoded",
                )?,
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
        let params = serde_json::to_value(command).or_json_error(
            ErrorCode::Internal,
            "Task turn control could not be encoded",
        )?;
        let value = endpoint.effect(scope, "task.turn_control", params).await?;
        // A harness without live steer (Muse) reports Unsupported as a receipt,
        // not a dispatch error. Surface it so the caller logs one line with
        // the reason; the mail stays queued for the inbox and the correction path.
        if serde_json::from_value::<TaskTurnControlReceipt>(value).is_ok_and(|receipt| {
            receipt.state == eliot_core::api::TaskTurnControlState::Unsupported
        }) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Task harness does not support live steer; mail stays unread",
            ));
        }
        Ok(())
    }

    pub(crate) async fn read_task_turn_journal(
        &self,
        admission: &TaskTurnAdmission,
    ) -> Result<Option<TaskTurnControlReceipt>> {
        let correction = self
            .state
            .store
            .read(|snapshot| snapshot.task_correction_readback(admission))?;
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
            .call("task.check_effort", binding.clone())
            .await?;
        if proof != binding {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Task effort check did not confirm the original scope and effort",
            ));
        }
        Ok(())
    }

    async fn record_native_session(
        &self,
        scope: &CommandScope,
        native_session: &TaskNativeSession,
        ready: bool,
    ) -> Result<bool> {
        let change = self
            .state
            .store
            .record_task_native_session(
                scope,
                &native_session.native_scope,
                &native_session.native_ref,
                ready,
            )
            .await?;
        self.state.bus.publish(&change.events);
        Ok(change.value)
    }

    async fn issue_task_credential(
        &self,
        scope: &CommandScope,
        instance: Option<&eliot_store::TaskInstanceBinding>,
    ) -> Result<String> {
        let credential = format!("{}{}", Ulid::generate(), Ulid::generate());
        let digest = eliot_core::api::inference::sha256_hex(credential.as_bytes());
        self.state
            .store
            .bind_task_credential(scope, &digest, instance)
            .await?;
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

    /// A revision card is acknowledged only by its committed source receipt.
    /// All other initial inputs settle from the exact turn acknowledgement.
    pub(crate) async fn send_task_turn(
        &self,
        op_id: &str,
        input: &TaskAttemptInitialSendParams,
        stop_id: Option<&str>,
    ) -> Result<(String, bool)> {
        let turn = match self.send_task_input(op_id, input).await {
            Ok(turn) => turn,
            Err(error) => {
                let mut store = self.state.store.admission().await;
                if !store.note_task_turn_send_failure(
                    input,
                    op_id,
                    error.code == ErrorCode::NativeNotDispatched,
                    now_ms(),
                )? && let Some(intent) = store.task_runtime_intent(&input.scope)?
                    && intent.initial_turn_op_id.as_deref() == Some(op_id)
                    && intent.attempt.status == AttemptStatus::Running
                    && let Ok(Some(turn)) = intent.retained_initial_turn()
                {
                    return Ok((turn.to_owned(), true));
                }
                if error.code == ErrorCode::NativeNotDispatched
                    || eliot_core::api::harness::is_codex_account_fence(&error)
                {
                    return Err(error);
                }
                return Err(error.with_code(ErrorCode::Unknown));
            }
        };
        let Some(stop_id) = stop_id else {
            return Ok((turn, false));
        };
        let change = self
            .state
            .store
            .record_task_turn(&input.scope, op_id, &turn, stop_id)
            .await?;
        self.state.bus.publish(&change.events);
        Ok((turn, change.value))
    }

    async fn send_task_input(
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
        let params = serde_json::to_value(request).or_json_error(
            ErrorCode::Internal,
            "Task input params could not be encoded",
        )?;
        let result = async {
            let effect =
                RuntimeEffect::prepare(&client.journal, op_id, Some(scope.rev), METHOD, params)
                    .await?;
            // An edit or revoke can win while the effect journal is being synced.
            {
                let store = self.state.store.admission().await;
                current_task_input_context(&store, scope, &runtime, false)?;
            }
            client.dispatch(effect).await
        }
        .await;
        if result
            .as_ref()
            .is_err_and(eliot_core::api::harness::is_codex_account_fence)
        {
            let mut store = self.state.store.admission().await;
            current_task_input_context(&store, scope, &runtime, false)?;
            let events = store.hold_task_provider_auth(scope, now_ms())?;
            self.state.bus.publish(&events);
        }
        decode_task_turn(&result?, "Task input")
    }

    /// Compose context under the same Store lock used to freeze the input.
    pub(crate) fn prepare_task_input_context(
        &self,
        store: &impl crate::rpc_latency::StoreChecks,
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
                store.task_request_history(&scope.task, scope.rev)?.as_ref(),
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
                let mut store = self.state.store.admission().await;
                let text = self.prepare_task_input_context(
                    &store,
                    &steer.scope,
                    steer.instruction(),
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

        let events = self
            .state
            .store
            .settle_task_detector_steer(steer, outcome, turn_id.as_deref())
            .await?;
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
            .read(|snapshot| snapshot.pending_task_revision_input(runtime))?;
        let Some((scope, operation)) = pending else {
            return Ok(false);
        };
        if !self.prove_task_input_unsent(runtime, &operation).await? {
            return Ok(false);
        }
        self.state
            .store
            .settle_unsent_task_revision_input(runtime, &scope, &operation, exited)
            .await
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
            .read(|snapshot| snapshot.applied_task_correction_turn(scope, op_id))?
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
            )
            .await?;
        if value.is_null() {
            return Ok(None);
        }
        decode_task_turn(&value, "Task detector steer readback").map(Some)
    }

    /// Whether this Attempt's named Runtime Job exists. Every local Task
    /// Runtime, detached or not, runs inside it, so on Windows its absence
    /// means no Runtime process of this Attempt is alive. Other platforms
    /// name no such Job and cannot prove absence this way.
    pub(crate) fn task_runtime_job_exists(
        &self,
        intent: &eliot_store::TaskRuntimeIntent,
    ) -> Result<bool> {
        if intent.custody_namespace.trim().is_empty() {
            // A start without a custody namespace is refused before spawn.
            return Ok(false);
        }
        #[cfg(windows)]
        {
            let name = platform::custody::agent_custody_name(
                &intent.custody_namespace,
                &task_scope_key(&intent.scope),
                intent.scope.r#gen,
            );
            platform::windows::named_job_exists(&name)
        }
        #[cfg(not(windows))]
        {
            Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "This platform cannot prove a Task Runtime absent without its recorded process",
            ))
        }
    }

    /// Prove from the start's own Runtime journal that it did no native work.
    /// The daemon creates the journal with its scope binding before spawn, so
    /// a binding-only journal is that proof. Anything else is not: recorded
    /// native work, a retained or rotated journal, or no journal at all, which
    /// cannot be told apart from evidence that was removed.
    pub(crate) async fn prove_task_start_unsent(&self, scope: &CommandScope) -> Result<()> {
        let unproven = |message: &str| Error::new(ErrorCode::ProcessCustodyUnproven, message);
        match open_runtime_journal(&self.state.data_root, scope.into(), false).await? {
            Some(journal) if journal.holds_only_binding().await? => Ok(()),
            Some(_) => Err(unproven(
                "Task start journal records native work without a recorded process",
            )),
            None if crate::update_backup::task_start_has_journal(&self.state.data_root, scope)? => {
                Err(unproven(
                    "Task start has only a retained Runtime journal; it cannot prove that no native work began",
                ))
            }
            None => Err(unproven(
                "Task start has no Runtime journal; Swarm cannot prove that no native work began",
            )),
        }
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
        let value = super::read_runtime_start(&client.client, &scope.into()).await?;
        decode_task_session(&value).map(Some)
    }

    /// Recheck start authority immediately before spawn without repeating dispatch.
    pub(crate) async fn authorize_task_start(&self, scope: &CommandScope) -> Result<bool> {
        scope.validate()?;
        let store = self.state.store.admission().await;
        store.authorize_task_runtime_dispatch(scope, now_ms())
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
            pre_native_exit: None,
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
            let harness = request.harness.as_str();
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
            if !self.authorize_task_start(&request.scope).await? {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task start was superseded before spawn",
                ));
            }
            let mut environment = build_process_environment(&request.profile)?;
            if request.target_environment.as_object() != Some(&environment) {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Task target environment differs from the approved process profile",
                ));
            }
            prepare_target_path(&mut environment, Some(harness))?;
            let binding = eliot_plugin::peer::journal::Binding::from(&request.scope);
            let runtime_temp = crate::update_backup::prepare_runtime_temp(
                &self.state.data_root,
                &binding,
                &self.state.store,
            )
            .await?;
            super::apply_runtime_environment(
                &mut environment,
                &request.workspace,
                runtime_temp.as_deref(),
            );
            request.target_environment = Value::Object(environment);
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
                // A failed RPC can be followed by daemon termination of a
                // healthy process. Its exit code and stderr cannot explain
                // the refusal. Keep the sanitized reply on that exact child.
                let owned = self
                    .state
                    .running
                    .lock_recover()
                    .task(&request.scope.execution_scope())
                    .filter(|entry| Some(&entry.identity) == receipt.process.as_ref())
                    .map(|entry| (Arc::clone(&entry.process), entry.endpoint.clone()));
                let error = if let Some((process, endpoint)) = owned {
                    let error =
                        diagnose_error(error, &endpoint.stderr, &endpoint.source_credentials);
                    if error.received_rpc_code().is_some() && !error.message.trim().is_empty() {
                        process.lock().await.launch_error = Some(error.clone());
                    }
                    error
                } else {
                    error
                };
                if pre_native_refusal(&error, &request.harness)
                    && receipt.first_turn_id.is_none()
                    && let Some(identity) = receipt.process.clone()
                {
                    let plugin_exit = async {
                        let intent = {
                            let store = self.state.store.readers().snapshot()?;
                            store.task_runtime_intent(&request.scope)?
                        }
                        .ok_or_else(|| {
                            Error::new(ErrorCode::NotFound, "Task start intent was not found")
                        })?;
                        let exit_code = self
                            .recover_task_exit(
                                &intent,
                                Some(&request.scope),
                                &identity,
                                &mut receipt.state,
                            )
                            .await?;
                        Ok::<_, Error>((exit_code, now_ms()))
                    }
                    .await;
                    match plugin_exit {
                        Ok((exit_code, observed_at_ms)) => {
                            #[cfg(windows)]
                            let drained = self
                                .drained_task_instance(&request.scope, &identity)
                                .await
                                .as_ref()
                                == Some(&request.scope);
                            #[cfg(not(windows))]
                            let drained = false;
                            // The Router settles this exact exit before removing the host entry.
                            receipt.process = None;
                            receipt.pre_native_exit = Some((identity, observed_at_ms, drained));
                            receipt.exit_code = exit_code;
                        }
                        Err(cleanup_error) => {
                            crate::logging::record(
                                &SecretPolicy::new(std::iter::once(&self.state.owner_token)),
                                "task.start_refusal_cleanup",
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
            let store = self.state.store.readers().snapshot()?;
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
        #[cfg(windows)]
        let (instance_dir, credential, retained_instance) = self.create_task_instance_dir(&key)?;
        #[cfg(not(windows))]
        let (instance_dir, credential) = self.create_instance_dir(&key)?;
        let journal = open_runtime_journal(&self.state.data_root, (&request.scope).into(), true)
            .await?
            .expect("creating a journal returns a writer");
        let harness = request.harness.as_str();
        let command = self.plugin_command(harness, &request.workspace, true, runtime_temp)?;
        if !self.authorize_task_start(&request.scope).await? {
            super::remove_empty_instance_dir(&instance_dir);
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Task start was superseded before plugin spawn",
            ));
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
        #[cfg(not(windows))]
        let retained_instance = None;
        let attempt_credential = self
            .issue_task_credential(&request.scope, retained_instance.as_ref())
            .await?;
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
        let mut starting = self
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
                crate::platform::custody::AgentSpawnError::ProgramUnrunnable(error)
                | crate::platform::custody::AgentSpawnError::NotSpawned(error) => {
                    error.with_code(ErrorCode::NativeSpawnRefused)
                }
                crate::platform::custody::AgentSpawnError::Uncertain(error) => {
                    error.with_code(ErrorCode::Unknown)
                }
            })?;
        let identity = starting.identity()?;
        receipt.process = Some(identity.clone());
        self.state
            .store
            .record_task_runtime_process(&request.scope, &identity)
            .await?;
        drop(startup);
        self.state.store.open_task_source(&request.scope).await?;

        let credential = starting.source_credential(credential);
        let crash_nonce = format!("{}{}", Ulid::generate(), Ulid::generate());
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
            starting.take_stderr()?,
            Arc::new(SecretPolicy::new(source_credentials.iter())),
            |_| {},
            format!(
                "{} {crash_nonce} {} ",
                crate::crash::PLUGIN_CRASH_LINE,
                identity.pid
            ),
        );
        let (command, connection) = match starting
            .attach(&self.state.agent_custodies, &scope_key, &crash_nonce)
            .await
        {
            Ok(attached) => attached,
            Err(error) => {
                let view = capture.view();
                let snapshot = capture
                    .finish(tokio::time::Instant::now() + super::STOP_GRACE)
                    .await;
                let error =
                    if error.code == ErrorCode::ProcessGone && snapshot.text.trim().is_empty() {
                        error.with_origin(
                            eliot_core::FailureOrigin::Swarm,
                            "Task plugin exited before attachment without a failure reason",
                        )
                    } else {
                        error
                    };
                return Err(diagnose_error(error, &view, &source_credentials));
            }
        };
        let client = self.install_task_plugin(
            &request.scope,
            TaskPluginAttachment {
                live_edits: false,
                command,
                connection,
                capture,
                identity,
                instance_dir: instance_dir.clone(),
                #[cfg(windows)]
                instance_bound: retained_instance.is_some(),
                retired_file: None,
                journal,
                source_credentials,
                credential: credential.clone(),
            },
        )?;
        let manifest = client
            .runtime_call(
                "initialize",
                serde_json::json!({
                    "protocol": eliot_plugin::protocol::PLUGIN_PROTOCOL,
                    "protocol_range": eliot_plugin::protocol::PLUGIN_PROTOCOL_RANGE,
                    "credential": credential,
                    "instance_dir": instance_dir.to_string_lossy(),
                    "store_root": self.state.data_root.join("plugins").to_string_lossy(),
                    "config": {}
                }),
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
            role: Some(request.role),
            deadlines: request.deadlines,
            profile: request.profile.clone(),
            workspace: request.workspace.to_string_lossy().into_owned(),
            target_environment: request.target_environment.clone(),
            task_credential: attempt_credential,
            task_stop_secret: stop_secret,
            task_data_root: self.state.data_root.to_string_lossy().into_owned(),
            task_data_scope: eliot_client::identity_data_scope(&self.state.data_root),
            native_session: request.resume_session.clone(),
            external_adoption: request.external_adoption,
            retained_adopted_workspace: request.retained_adopted_workspace,
        };
        let endpoint = self.retained_task_plugin(&request.scope)?;
        let native = endpoint
            .effect(
                &request.scope,
                "task.start",
                serde_json::to_value(start_params).or_json_error(
                    ErrorCode::Internal,
                    "Task plugin start params could not be encoded",
                )?,
            )
            .await;
        let (native_session, start_error) = match native {
            Ok(native) => (decode_task_session(&native)?, None),
            Err(error) if pre_native_refusal(&error, harness) => return Err(error),
            Err(error) => {
                // Legacy custody readback can return a pinned session even
                // when startup failed before the event stream was ready.
                let session = endpoint
                    .call(
                        "task.start_readback",
                        serde_json::to_value(&request.scope)
                            .or_json_error(ErrorCode::Internal, "encode Task start scope")?,
                    )
                    .await;
                match session {
                    // Only a definite adapter refusal with no bound session
                    // can use the pre-input path. Lost replies stay unknown.
                    Ok(Value::Null)
                        if error.received_rpc_code().is_some()
                            && matches!(
                                error.code,
                                ErrorCode::NativeSpawn
                                    | ErrorCode::NativeNotDispatched
                                    | ErrorCode::ProfileError
                                    | ErrorCode::Unsupported
                            ) =>
                    {
                        return Err(error
                            .with_code(ErrorCode::NativeNotDispatched)
                            .with_where("task.start.before_session"));
                    }
                    Err(readback)
                        if error.code == ErrorCode::Unsupported
                            && readback.code == ErrorCode::Unsupported
                            && error.received_rpc_code().is_some()
                            && readback.received_rpc_code().is_some() =>
                    {
                        return Err(error
                            .with_code(ErrorCode::NativeNotDispatched)
                            .with_where("task.start.before_session"));
                    }
                    Ok(value) => (
                        decode_task_session(&value)
                            .map_err(|_| error.clone().with_code(ErrorCode::Unknown))?,
                        Some(error),
                    ),
                    Err(_) => return Err(error.with_code(ErrorCode::Unknown)),
                }
            }
        };
        if (request.resume_session.is_some()
            || request.external_adoption
            || request.retained_adopted_workspace)
            && request.resume_session.as_ref() != Some(&native_session)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task start returned a different native session",
            ));
        }
        let scope = &request.scope;
        receipt.native_session = Some(native_session.clone());
        if let Some(error) = start_error {
            self.record_native_session(scope, &native_session, false)
                .await?;
            if self
                .read_live_task_start(scope)
                .await
                .ok()
                .flatten()
                .as_ref()
                != Some(&native_session)
            {
                return Err(error.with_code(ErrorCode::Unknown));
            }
        }
        if self
            .record_native_session(scope, &native_session, true)
            .await?
        {
            return Ok(());
        }

        let result = if let Some(turn) = intent.retained_initial_turn()? {
            let resumed = self
                .state
                .store
                .record_task_resume(
                    scope,
                    &native_session.native_scope,
                    &native_session.native_ref,
                )
                .await?;
            self.state.bus.publish(&resumed.events);
            Ok((turn.to_owned(), resumed.value))
        } else {
            let send = {
                let mut store = self.state.store.admission().await;
                let mut text = request.initial_input.clone();
                if request.resume_session.is_some() {
                    text = self.prepare_task_input_context(&store, scope, &text, None)?;
                } else if intent.attempt.role == AttemptRole::Executor
                    && store.task_definition(&scope.task)?.1.kind == TaskKind::Report
                {
                    text.push_str(REPORT_SUBMISSION_GUIDANCE);
                }
                store.begin_task_initial_turn(
                    scope,
                    &request.initial_turn_op_id,
                    Ok(text),
                    now_ms(),
                )?
            };
            match send {
                Some((op, input)) => {
                    self.send_task_turn(&op, &input, Some(&request.stop_op_id))
                        .await
                }
                None => Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task initial turn was not admitted",
                )),
            }
        };
        let error = match result {
            Ok((turn, accepted)) => {
                receipt.first_turn_id = Some(turn);
                if accepted {
                    return Ok(());
                }
                Error::new(
                    ErrorCode::Unknown,
                    "Task turn arrived after its launch fence closed",
                )
            }
            Err(error) if eliot_core::api::harness::is_codex_account_fence(&error) => {
                return Err(error);
            }
            Err(error)
                if matches!(
                    error.code,
                    ErrorCode::NativeNotDispatched | ErrorCode::Unknown
                ) =>
            {
                error
            }
            Err(error) => return Err(error),
        };
        // An edit can win before admission, during dispatch or before the
        // receipt. Reconcile the exact session once for all three cases.
        if self
            .record_native_session(scope, &native_session, true)
            .await?
        {
            return Ok(());
        }
        Err(error)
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
            pre_native_exit: None,
            exit_code: None,
            native_session: None,
            first_turn_id: None,
            state: TaskRuntimeState::Unknown,
        };
        let result: Result<eliot_store::TaskStopProof> = async {
            scope.validate()?;
            let (intent, prior, idle_pause) = {
                let mut store = self.state.store.admission().await;
                let prior = store.begin_task_stop(&scope, now_ms())?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeNotDispatched,
                        "Task stop is no longer open",
                    )
                })?;
                let intent = store.task_runtime_intent(&scope)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "Task stop intent was not found")
                })?;
                let idle_pause = intent.attempt.role == AttemptRole::Executor
                    && intent.process_identity.is_some()
                    && store.retained_owner_pause_for_stop(&scope, scope.rev)?
                    && store.prove_task_stop_turn(&scope).is_ok();
                (intent, prior, idle_pause)
            };
            #[cfg(windows)]
            self.require_local_task_custody(&intent.custody_namespace)
                .await?;
            receipt.native_session = task_native_session(&intent.native_scope, &intent.native_ref)?;
            receipt.process = intent.process_identity.clone();
            let proof = if let Some(proof) = intent
                .workspace
                .as_ref()
                .and_then(|work| work.stop_proof.clone())
            {
                // A parked Attempt can already have closed custody from a different stop operation.
                proof
            } else if let Some(identity) = &receipt.process {
                // An idle executor has no interrupt to drain. Close the owned
                // family directly and still prove exit, journal drain and WIP.
                if !idle_pause
                    && prior == eliot_core::CommandState::Accepted
                    && !intent.custody_namespace.trim().is_empty()
                {
                    self.request_task_shutdown(&scope, identity).await?;
                }
                let runtime = self
                    .state
                    .store
                    .read(|snapshot| snapshot.task_source_runtime(&scope))?;
                let exit_code = self
                    .recover_task_exit(&intent, runtime.as_ref(), identity, &mut receipt.state)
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
                if receipt.state != TaskRuntimeState::MissingJournalAfterExit {
                    receipt.state = if error.code == ErrorCode::NativeNotDispatched {
                        TaskRuntimeState::Refused
                    } else {
                        TaskRuntimeState::CustodyRetained
                    };
                }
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
        process.lock().await.shutdown_requested = true;
        let shutdown = tokio::time::timeout(
            super::RPC_DEADLINE * 2 + super::STOP_GRACE,
            endpoint.effect(
                scope,
                "task.stop",
                serde_json::to_value(scope).map_err(|_| {
                    Error::new(ErrorCode::Internal, "Task Stop scope could not be encoded")
                })?,
            ),
        )
        .await
        .map_err(|_| Error::new(ErrorCode::Timeout, "Task plugin shutdown did not finish"))
        .and_then(|result| result.and_then(super::validate_shutdown));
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

    pub(crate) async fn next_task_exit(&self) -> (CommandScope, ProcessIdentity) {
        self.state
            .task_exit_rx
            .lock()
            .await
            .recv()
            .await
            .expect("host owns the sender")
    }

    fn install_task_plugin(
        &self,
        scope: &CommandScope,
        attachment: TaskPluginAttachment,
    ) -> Result<super::PluginClient> {
        let client = attachment.connection.client();
        let (command, capture) = (attachment.command, attachment.capture);
        let progress_observer = command.observer();
        let endpoint = PluginEndpoint {
            client: client.clone(),
            journal: attachment.journal,
            stderr: capture.view(),
            source_credentials: Arc::clone(&attachment.source_credentials),
        };
        let (reader_exit, source_reader_exit) = tokio::sync::watch::channel(None);
        let process = Arc::new(Mutex::new(TaskPluginProcess {
            child: command,
            stderr: Some(capture),
            launch_error: None,
            shutdown_requested: false,
            exit: None,
            family_closed: false,
            source_reader_exit,
        }));
        let owner = scope.execution_scope();
        {
            let mut running = self.state.running.lock_recover();
            let Entry::Vacant(slot) = running.0.entry(owner.clone()) else {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Task Attempt already has an owned plugin",
                ));
            };
            slot.insert(RunningPlugin::Task(TaskPluginEntry {
                endpoint: endpoint.clone(),
                live_edits: attachment.live_edits,
                process: Arc::clone(&process),
                identity: attachment.identity.clone(),
                instance_dir: attachment.instance_dir,
                #[cfg(windows)]
                bound_start: attachment.instance_bound.then(|| scope.clone()),
                retired_file: attachment.retired_file,
            }));
        }
        match progress_observer {
            Ok(observer) => self.state.monitoring.attach_task_progress(scope, observer),
            Err(error) => crate::logging::record(
                &eliot_core::SecretPolicy::new(attachment.source_credentials.iter()),
                "task.progress_observation_unavailable",
                &[("context_id", &scope.task)],
                Some(&error),
            ),
        }
        let process = Arc::downgrade(&process);
        tokio::spawn(super::source_intake::serve_plugin_requests(
            attachment.connection,
            super::source_intake::TaskEventSource {
                store: self.state.store.clone(),
                bus: self.state.bus.clone(),
                source_credentials: attachment.source_credentials,
                state: Arc::downgrade(&self.state),
                runtime: scope.clone(),
                expected_credential: attachment.credential,
                journal: endpoint.journal.clone(),
                reader_exit,
            },
        ));
        let state = Arc::downgrade(&self.state);
        let runtime = scope.clone();
        tokio::spawn(async move {
            endpoint.client.wait_closed().await;
            // A disconnected reader is not an exit. Leave the child available
            // to Stop while the custody handle waits for the last member.
            let mut progress = None;
            let (process, state) = loop {
                let wait = {
                    let Some(process) = process.upgrade() else {
                        return;
                    };
                    let guard = process.lock().await;
                    if guard.family_closed {
                        return;
                    }
                    guard.child.family_exit_wait()
                };
                let result = wait.await;
                let (Some(process), Some(state)) = (process.upgrade(), state.upgrade()) else {
                    return;
                };
                let Err(error) = result else {
                    break (process, state);
                };
                drop(process);
                let retrying = progress.is_some();
                let progress = progress.get_or_insert_with(|| state.progress.subscribe());
                crate::logging::record(
                    &SecretPolicy::new(endpoint.source_credentials.iter()),
                    "task.plugin_exit_recovery",
                    &[
                        ("context_id", &runtime.task),
                        ("attempt", &runtime.attempt_id),
                    ],
                    Some(&error),
                );
                #[cfg(any(windows, target_os = "linux"))]
                let _ = PluginHost { state }
                    .report_runtime_custody(&owner, &attachment.identity, &error)
                    .await;
                // Re-arm once even on an idle daemon: a family exit alone
                // won't signal progress. Pace further failures by host events.
                if retrying && progress.changed().await.is_err() {
                    return;
                }
            };
            // Preserve exit status and diagnostics before readback can take
            // the termination path. Only readback may release the Attempt.
            process.lock().await.observe_exit(&owner, &endpoint).await;
            let _ = state.task_exits.send((runtime, attachment.identity)).await;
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
            let change = self
                .state
                .store
                .settle_task_start_adoption(scope, readback, &identity, &session)
                .await?;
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
        if !super::runtime_platform::is_retained_runtime(&identity) {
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
        #[cfg(windows)]
        let instance_bound = {
            let start = scope.clone();
            crate::common::read_snapshot(&self.state.projection_readers, move |store| {
                store.task_instance_binding(&start)
            })
            .await?
            .is_some_and(|binding| {
                instance_dir.file_name().and_then(|leaf| leaf.to_str())
                    == Some(binding.leaf.as_str())
            })
        };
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
        let adopted = self
            .state
            .store
            .settle_task_start_adoption(scope, readback, &identity, &session)
            .await?;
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
                #[cfg(windows)]
                instance_bound,
                retired_file: super::HarnessCapabilities::of(harness)
                    .retired_instance_file
                    .and_then(|file| {
                        crate::platform::script_file::directory_identity(&instance_dir)
                            .ok()
                            .map(|id| (file, id))
                    }),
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
            pre_native_exit: None,
            exit_code: None,
            native_session: None,
            first_turn_id: intent.turn_id.clone(),
            state: TaskRuntimeState::Unknown,
        };
        let Some(identity) = &intent.process_identity else {
            return Ok(receipt);
        };
        let recovered = self
            .recover_task_exit(intent, Some(original_start), identity, &mut receipt.state)
            .await;
        #[cfg(windows)]
        let detached = self.detached_runtime_enabled(&intent.attempt.route_binding.harness);
        #[cfg(target_os = "linux")]
        let detached = super::runtime_platform::is_retained_runtime(identity);
        #[cfg(any(windows, target_os = "linux"))]
        if let Err(error) = &recovered
            && error.code != ErrorCode::ProcessCustodyForeign
            && detached
        {
            self.report_runtime_custody(&intent.scope.execution_scope(), identity, error)
                .await?;
        }
        if receipt.state == TaskRuntimeState::MissingJournalAfterExit {
            return Ok(receipt);
        }
        receipt.exit_code = recovered?;
        receipt.native_session = task_native_session(&intent.native_scope, &intent.native_ref)?;
        receipt.state = TaskRuntimeState::Stopped;
        Ok(receipt)
    }

    /// Both a committed Stop and original-start recovery need the same
    /// family exit, source drain and exact turn evidence, for every role.
    async fn recover_task_exit(
        &self,
        intent: &eliot_store::TaskRuntimeIntent,
        runtime: Option<&CommandScope>,
        exited: &ProcessIdentity,
        state: &mut TaskRuntimeState,
    ) -> Result<Option<i32>> {
        let scope = &intent.scope;
        let (exit_code, reader_exit) = self
            .prove_task_plugin_exit(
                scope,
                &intent.custody_namespace,
                exited,
                #[cfg(windows)]
                runtime.filter(|_| {
                    self.detached_runtime_enabled(&intent.attempt.route_binding.harness)
                }),
            )
            .await?;
        let missing_journal = || {
            Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task source recovery needs the original Runtime journal",
            )
        };
        let Some(runtime) = runtime else {
            if reader_exit == Some(TaskSourceReaderExit::Unsettled) {
                return Err(missing_journal());
            }
            self.prove_task_terminal_or_readback(scope, None, exited)
                .await?;
            return Ok(exit_code);
        };
        let secrets: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
        let Some(journal) =
            open_runtime_journal(&self.state.data_root, runtime.into(), false).await?
        else {
            *state = TaskRuntimeState::MissingJournalAfterExit;
            return Err(missing_journal());
        };
        // Family exit is already proven. A retained correction receipt can
        // settle the send and identify the exact turn for terminal proof.
        for (frame, digest, batch) in journal.pending().await? {
            let eliot_plugin::peer::journal::Batch::Task(batch) = batch else {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task journal contains an unrelated source",
                ));
            };
            let prepared =
                eliot_store::PreparedTaskSourceBatch::from_frame(runtime, batch, &secrets, frame)?;
            let change =
                super::source_intake::commit_task_source(&self.state.store, prepared, None).await?;
            self.state.bus.publish(&change.events);
            journal.ack(frame, digest, &change.value).await?;
        }
        self.state
            .store
            .sync_runtime_journal_wait(&runtime.execution_scope(), false)
            .await?;
        self.settle_unsent_task_revision(runtime, true).await?;
        self.recover_task_detector_after_exit(scope, runtime, exited)
            .await?;
        self.prove_task_terminal_or_readback(scope, Some(runtime), exited)
            .await?;
        Ok(exit_code)
    }

    async fn recover_task_detector_after_exit(
        &self,
        scope: &CommandScope,
        runtime: &CommandScope,
        exited: &ProcessIdentity,
    ) -> Result<()> {
        let (steer, target, committed_turn) = {
            let store = self.state.store.readers().snapshot()?;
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
                self.task_turn_evidence(&target, Some(&steer.op_id), false)
                    .await?
                    .matched_turn_id
            }
        };
        if let Some(turn) = turn {
            let events = self
                .state
                .store
                .record_task_detector_after_exit(scope, runtime, exited, &steer, &turn)
                .await?;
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
        let stop = scope.clone();
        let original = runtime.cloned();
        let process = exited.clone();
        let readback =
            crate::common::read_snapshot(&self.state.projection_readers, move |store| match store
                .prove_task_stop_turn(&stop)
            {
                Ok(()) => Ok(None),
                Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => {
                    let target =
                        store.task_terminal_readback(&stop, original.as_ref(), &process)?;
                    Ok(Some((target, error)))
                }
                Err(error) => Err(error),
            })
            .await?;
        let Some((target, missing)) = readback else {
            return Ok(());
        };
        let target = target.ok_or_else(|| missing.clone())?;
        let outcome = match self
            .task_turn_evidence(&target, None, runtime.is_none())
            .await
        {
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
        let event = self
            .state
            .store
            .record_task_terminal_after_exit(scope, exited, &target, outcome)
            .await?;
        if let Some(event) = event {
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
    ) -> Result<(Option<i32>, Option<TaskSourceReaderExit>)> {
        #[cfg(windows)]
        self.require_local_task_custody(namespace).await?;
        let owner = scope.execution_scope();
        #[cfg(target_os = "linux")]
        let detached = super::runtime_platform::is_retained_runtime(identity);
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
            let finished = tokio::time::timeout(
                super::STOP_GRACE,
                process.source_reader_exit.wait_for(Option::is_some),
            )
            .await;
            return match finished {
                Ok(Ok(exit)) => Ok((exit_code, *exit)),
                _ => Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task source reader exit was not observed",
                )),
            };
        }

        // The Linux detached path already checked its container namespace.
        if detached {
            return Ok((None, None));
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
            return Ok((None, None));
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
        Ok((None, None))
    }

    #[cfg(windows)]
    async fn require_local_task_custody(&self, namespace: &str) -> Result<()> {
        let store = self.state.store.readers().snapshot()?;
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

    #[cfg(windows)]
    pub(crate) async fn drained_task_instance(
        &self,
        scope: &CommandScope,
        identity: &ProcessIdentity,
    ) -> Option<CommandScope> {
        let (start, process) = {
            let running = self.state.running.lock_recover();
            let entry = running.task(&scope.execution_scope())?;
            let start = entry.bound_start.as_ref()?;
            if &entry.identity != identity {
                return None;
            }
            (start.clone(), Arc::clone(&entry.process))
        };
        let process = process.lock().await;
        (process.family_closed
            && *process.source_reader_exit.borrow() == Some(TaskSourceReaderExit::Drained))
        .then_some(start)
    }

    pub(crate) async fn retire_task_plugin(
        &self,
        scope: &CommandScope,
        identity: &ProcessIdentity,
    ) {
        let owner = scope.execution_scope();
        let retired = {
            let mut running = self.state.running.lock_recover();
            if running.task(&owner).map(|entry| &entry.identity) != Some(identity) {
                return;
            }
            running.0.remove(&owner)
        };
        if let Some(RunningPlugin::Task(entry)) = retired {
            self.state.monitoring.detach_task_progress(scope);
            // A bound Windows instance belongs to the committed terminal
            // cleanup path, even when it happens to be empty at Stop.
            #[cfg(windows)]
            if entry.bound_start.is_some() {
                return;
            }
            #[cfg(any(windows, target_os = "linux"))]
            if let Some((file, identity)) = entry.retired_file {
                let key = super::AgentKey {
                    id: task_scope_key(scope),
                    generation: scope.r#gen,
                };
                self.retire_instance_file(&key, &entry.instance_dir, &identity, file);
            }
            super::remove_empty_instance_dir(&entry.instance_dir);
        }
    }
}

fn pre_native_refusal(error: &Error, harness: &str) -> bool {
    error.code == ErrorCode::NativeSpawnRefused
        || (error.code == ErrorCode::NativeNotDispatched
            && error.failure_where.as_deref() == Some("task.start.before_session"))
        || (error.code == ErrorCode::AuthRequired
            && error
                .failure_where
                .as_deref()
                .and_then(|location| location.strip_prefix("plugin."))
                .and_then(|location| location.strip_suffix(".start.auth_list"))
                == Some(harness))
}

#[cfg(any(windows, target_os = "linux"))]
fn task_session_readback(value: &Value, harness: &str) -> Result<TaskNativeSession> {
    if let Some(manifest) = value.get("manifest") {
        super::compatible_manifest(manifest.clone(), harness)?;
    } else {
        // Earlier Task Runtime readbacks omit the manifest and ran only v1.0.
        eliot_plugin::protocol::validate_plugin_protocol(eliot_plugin::protocol::PLUGIN_PROTOCOL)?;
    }
    decode_task_session(value)
}

fn decode_task_turn(value: &Value, source: &str) -> Result<String> {
    value["turn_id"]
        .as_str()
        .filter(|id| !id.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                format!("{source} omitted its exact turn ID"),
            )
        })
}

fn decode_task_session(value: &Value) -> Result<TaskNativeSession> {
    let session = TaskNativeSession {
        native_scope: value["native_scope"].as_str().unwrap_or_default().into(),
        native_ref: value["native_ref"].as_str().unwrap_or_default().into(),
    };
    session.validate()?;
    Ok(session)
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

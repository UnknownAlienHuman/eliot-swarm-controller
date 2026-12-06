use crate::profile_config::ProfileFields;
use crate::{
    events::{self, EventConfig, EventHandle, TurnFacts},
    mcp::{
        McpReadback, cloud_hostname_from_profile, compute_disables, compute_owner_disables,
        compute_plugin_disables, merge_status_page, parse_status_page, policy_from_profile,
        require_minimal_own_server, synthetic_apps_disable, synthetic_swarm_owner_disables,
    },
    native::{
        NativeClient, NativeFrame, NativeLaunch, NativeProcess, StreamState,
        WORKSPACE_ROUTING_TIMEOUT_LOCATION,
        types::{
            NativeClientInfo, NativeCollaborationMode, NativeCollaborationModeKind,
            NativeCollaborationSettings, NativeInitializeCapabilities, NativeInitializeParams,
            NativeInitializeResponse, NativeModelEntry, NativeSandboxMode, NativeTextUserInput,
            NativeThreadCompactStartParams, NativeThreadCompactStartResponse,
            NativeThreadConfigOverrides, NativeThreadResumeParams, NativeThreadStartParams,
            NativeThreadUnarchiveParams, NativeTurnInterruptParams, NativeTurnStartParams,
            NativeTurnStartResponse, NativeTurnSteerParams, NativeTurnSteerResponse,
            NativeUserInput, ThreadReadback, ThreadStartReadback,
        },
    },
    observe::{self, ObserverSession},
    route::CodexRoute,
    task_hooks::{HookConfig, TaskHooks},
};
use eliot_core::ErrorCode;
use eliot_core::TaskSourceBatch;
use eliot_core::api::TaskHookSurface::CodexAppServer0174;
use eliot_core::api::native_profile::{CollaborationMode, SandboxPermissions};
use eliot_core::api::{
    TaskTurnAction, TaskTurnCommand, TaskTurnControlReceipt, TaskTurnControlState,
};
use eliot_core::{
    CommandScope, CompactionFailure, CompactionFailureStage, ContextOutcome, CyberAccessProgram,
    Error, InjectArgs, InjectPoint, McpPolicy, NativeStoreBinding, Result, RuntimeDeadlines,
    SecretPolicy, TaskAttemptInitialSendParams, TaskAttemptStartParams, TaskNativeSession,
    TaskRevisionAck, TaskRevisionChangedParams,
};
use eliot_plugin::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    DiscoverParams, InitializeParams, MAX_EVENT_BYTES, MAX_TEXT_BYTES, ObserverAttachParams,
    ObserverDetachParams, ObserverSnapshotParams, Peer, PeerClient, PluginManifest, RpcRequest,
    native_transport::NATIVE_QUEUE_OVERFLOW_AT_EOF,
    native_transport::NativeFrameReceiver,
    protocol::{
        AgentStartBlocker, ArchivedResumeBinding, NativeArchiveParams, NativeTurnEvidenceRequest,
        ProfileStoreParams, stream_sources,
    },
    resume::ResumePreflight,
    retry::{Readiness, Retry, RetryFact, RetryOperation, settle_readiness},
    session::{
        ModelSelection, attach_reply_diagnostics, begin_stop, decode, ensure_dedicated_reader,
        ensure_reader_harness, initialize_fields_valid, is_passed_env, is_secret_name,
        native_no_write, not_initialized, parse_resume_subject, paths_equal,
        register_native_process, rejected_control, request_reply_ids,
        target_environment as shared_target_environment, unknown_control, unknown_snapshot,
        validate_binding, validate_identity, validate_source_plan, with_claimed_context,
        with_context_points, with_model_catalogue_diagnostic,
    },
    skill,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, interval, timeout_at},
};

const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const TASK_TERMINAL_READBACK_INTERVAL: Duration = Duration::from_secs(5);
// Leave time for turn dispatch and a reply inside the daemon's call budgets.
const AGENT_RESTART_BUDGET: Duration = Duration::from_secs(20);
const AGENT_RESTART_SEND_BUDGET: Duration = Duration::from_secs(25);
const TASK_RESTART_BUDGET: Duration = Duration::from_secs(55);
const COMPACTION_TIMEOUT: Duration = Duration::from_secs(120);
const LIVE_POLL_INTERVAL: Duration = Duration::from_secs(1);
const LIVE_POLL_DEADLINE: Duration = Duration::from_secs(2);
const TURN_PAGE_SIZE: u32 = 1000;
const MAX_TURN_PAGES: usize = 16;
const ITEM_PAGE_SIZE: u32 = 1000;
const MAX_ITEM_PAGES: usize = 16;
const TASK_REPORTING_INSTRUCTIONS: &str = r#"Call the managed Swarm tool `swarm_run` with one of these arguments:
- Progress: `{"command":"task.note","args":{"text":"<progress>"}}`
- Completion: `{"command":"task.done","args":{"text":"<summary>"}}`
- Blocker: `{"command":"task.blocked","args":{"text":"<reason>"}}`

The tool inherits this Attempt's authority. Keep the returned receipt and operation ID. If the shell can reach the daemon, `swarm task note "<progress>"`, `swarm task done "<summary>"`, and `swarm task blocked "<reason>"` also work."#;

#[derive(Default)]
struct CodexPlugin {
    initialized: Option<Initialized>,
    session: Option<AgentSession>,
    pending_resume: Option<Box<PreparedThread>>,
    failed_start: Option<FailedStart>,
    failed_attach: Option<FailedAttach>,
    observer: Option<ObserverSession>,
    task_session: Option<TaskSession>,
    daemon_peer: Option<watch::Receiver<Option<PeerClient>>>,
    detached: bool,
}

/// A TaskAttempt native session retains its original start fence across a
/// revision change. The native source publishes under that Runtime identity.
struct TaskSession {
    /// Immutable owner identity and original start operation. Revision
    /// changes never rewrite this fence; it is used for start readback.
    start_scope: CommandScope,
    /// Current authorized scope. The next first-business send must use this
    /// exact scope, including its operation id.
    authorized_scope: CommandScope,
    workspace: PathBuf,
    native_scope: String,
    native_ref: String,
    selected_model: String,
    selected_effort: Option<String>,
    cyber_access_program: Option<CyberAccessProgram>,
    native: NativeProcess,
    client: NativeClient,
    principal: Option<CodexPrincipal>,
    network_permission_revoked: watch::Receiver<bool>,
    resumed: bool,
    last_turn: Option<TaskInitialTurn>,
    last_detector_steer: Option<TaskDetectorSteer>,
    revision_ack: Option<TaskRevisionAck>,
    launch: TaskAttemptStartParams,
    event_turn: watch::Sender<TaskEventTurn>,
    completed_turn: watch::Receiver<Option<String>>,
    deadline_dispatch_closed: watch::Receiver<bool>,
    event_actor: Option<JoinHandle<Result<()>>>,
    fact_sink: std::sync::Arc<TaskFactSink>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskHookQualificationRequest {
    profile: Value,
    target_environment: Value,
}

impl TaskSession {
    fn require_deadline_turn_authority(&self) -> Result<()> {
        if self.event_actor.is_none() || *self.deadline_dispatch_closed.borrow() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Task Runtime dispatch is closed while deadline or journal custody is resolved",
            ));
        }
        Ok(())
    }

    fn restart_required(&self) -> bool {
        *self.network_permission_revoked.borrow()
            || *self.native.stream_state().borrow() == StreamState::Overflow
    }

    async fn terminate_native(&mut self, force: bool, deadline: Instant) -> Result<()> {
        let settled = match &*self.event_turn.borrow() {
            TaskEventTurn::Idle => true,
            TaskEventTurn::Pending => false,
            TaskEventTurn::Bound { turn_id, .. } => {
                self.completed_turn.borrow().as_ref() == Some(turn_id)
            }
        };
        match self.native.terminate(force, deadline).await {
            Ok(_) => Ok(()),
            Err(error)
                if settled
                    && self.native.transport.process_exit_observed()
                    && error.failure_where.as_deref() == Some(NATIVE_QUEUE_OVERFLOW_AT_EOF) =>
            {
                // The fact actor still has to drain its retained journal prefix.
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    async fn settle_turn_for_shutdown(&mut self, stop: &CommandScope) -> Result<()> {
        let turn = self.event_turn.borrow().clone();
        let (scope, turn_id) = match turn {
            TaskEventTurn::Idle => return Ok(()),
            TaskEventTurn::Pending => {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Codex Task shutdown could not identify the dispatched turn",
                ));
            }
            TaskEventTurn::Bound { scope, turn_id, .. } => (scope, turn_id),
        };
        if self.completed_turn.borrow().as_ref() == Some(&turn_id) {
            return Ok(());
        }
        let params = task_interrupt_params(&self.native_ref, &turn_id)?;
        let until = Instant::now() + RPC_TIMEOUT;
        let interrupt = async {
            self.fact_sink
                .retain(
                    &scope,
                    eliot_core::NativeEvent {
                        kind: "turn.notice".to_owned(),
                        native_id: stop.op_id.clone(),
                        data: json!({"code":"task_shutdown_interrupt", "turn_id":turn_id, "stop":stop}),
                        ts: None,
                    },
                )
                .await?;
            if self
                .fact_sink
                .begin_interrupt(&stop.op_id, stop.rev, &params)
                .await?
            {
                let _ = self.client.call("turn/interrupt", params, until).await;
            }
            Ok::<_, Error>(())
        };
        // A native reply can be lost. Only source acknowledgement closes the turn.
        let settled = async {
            self.completed_turn
                .wait_for(|completed| completed.as_ref() == Some(&turn_id))
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Codex Task source closed before terminal turn acknowledgement",
                    )
                })?;
            Ok(())
        };
        tokio::pin!(settled);
        tokio::time::timeout_at(until, async {
            tokio::select! {
                biased;
                result = &mut settled => result,
                result = interrupt => { result?; settled.await }
            }
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Timeout,
                "Codex Task shutdown timed out waiting for terminal turn acknowledgement",
            )
        })?
    }
}

fn task_interrupt_params(thread_id: &str, turn_id: &str) -> Result<Value> {
    serde_json::to_value(NativeTurnInterruptParams {
        thread_id: thread_id.to_owned(),
        turn_id: turn_id.to_owned(),
    })
    .map_err(|_| Error::new(ErrorCode::Internal, "Task interrupt could not be encoded"))
}

#[derive(Clone)]
enum TaskEventTurn {
    Idle,
    Pending,
    Bound {
        scope: CommandScope,
        turn_id: String,
        started_at: events::TaskClock,
    },
}

struct TaskParentTurnBinding {
    scope: CommandScope,
    thread_id: String,
    turn_id: String,
    started_retained: bool,
}

struct TaskFactRuntime {
    scope: CommandScope,
    limits: RuntimeDeadlines,
    daemon_peer: watch::Receiver<Option<PeerClient>>,
    journal: eliot_plugin::peer::journal::Journal,
    secrets: SecretPolicy,
    codex_home: PathBuf,
    model_secrets: Vec<String>,
    progress: eliot_plugin::runtime_progress::RuntimeProgressPulse,
    completed_turn: watch::Sender<Option<String>>,
    deadline_dispatch_closed: watch::Sender<bool>,
    network_permission_revoked: watch::Sender<bool>,
}

struct TaskFactSink {
    runtime: std::sync::Arc<TaskFactRuntime>,
    sink: std::sync::Arc<eliot_plugin::CommitSink>,
    credential: String,
    retained: watch::Sender<bool>,
}

struct TaskInitialTurn {
    scope: CommandScope,
    input_digest: String,
    /// None means the native effect was dispatched or is otherwise
    /// unresolved. It must never be sent again for this scope.
    turn_id: Option<String>,
}

fn task_native_input(text: String, corrections: Vec<String>) -> Vec<NativeUserInput> {
    std::iter::once(text)
        .chain(corrections)
        .map(|text| NativeUserInput::Text(NativeTextUserInput::text(text)))
        .collect()
}

struct TaskDetectorSteer {
    scope: CommandScope,
    op_id: String,
    previous_turn_id: String,
    input_digest: String,
    corrections: Option<eliot_core::TaskInputCorrections>,
    started_at: events::TaskClock,
    turn_id: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskDetectorReadbackParams {
    scope: CommandScope,
    op_id: String,
    previous_turn_id: String,
}

struct Initialized {
    protocol: eliot_plugin::protocol::PluginProtocolVersion,
    credential: String,
    instance_dir: String,
    journal_root: Option<PathBuf>,
    discovery_only: bool,
}

/// One start already settled failed: the daemon retires this plugin process
/// and never re-sends agent.start.
struct FailedStart;

/// One observer attach already settled failed: the daemon opens a fresh
/// reader for any later attach.
struct FailedAttach;

fn is_proven_observer_start_failure(error: &Error) -> bool {
    error.code == ErrorCode::NativeStartFailed
}

/// A scope refusal is raised before any pinned reader spawns or thread is
/// read, after only the read-only store probe ran and was cleaned up, so it
/// proves the refused attach had no native effect.
fn is_proven_scope_refusal(error: &Error) -> bool {
    error.code == ErrorCode::ScopeMismatch
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SessionPhase {
    Ready,
    Unknown,
    Stopped,
}

struct AgentSession {
    agent_id: String,
    generation: i64,
    start_command_id: String,
    phase: SessionPhase,
    thread_id: Option<String>,
    native_scope: String,
    /// Native-selected model id (requested or the `isDefault` native
    /// default): what thread and turn wire fields actually carry. The
    /// requested value (present or absent) is reported once in the start
    /// result; the effective value is this selection plus native readback.
    selected_model: String,
    /// Pinned reasoning effort, or `None` when the profile omitted it and
    /// the native/provider default is preserved by omitting the wire field.
    selected_effort: Option<String>,
    cyber_access_program: Option<CyberAccessProgram>,
    /// Actual native readback effort from thread start/resume. Used only to
    /// preserve the native selection through the full collaboration-settings
    /// replacement when the profile effort is omitted; `requested` stays
    /// absent and the normal turn `effort` field stays omitted.
    native_effort: Option<String>,
    collaboration_mode: Option<NativeCollaborationModeKind>,
    secrets: Vec<String>,
    native: NativeProcess,
    native_client: NativeClient,
    launch: NativeLaunch,
    principal: Option<CodexPrincipal>,
    restart: Option<Box<AgentRestart>>,
    events: EventHandle,
    deadlines: Option<AgentDeadlineGuard>,
    current_turn: Option<(String, String)>,
    stop_command_id: Option<String>,
}

struct AgentRestart {
    params: AgentStartParams,
    plan: ValidatedStartPlan,
}

pub(crate) const NETWORK_PERMISSION_REVOKED: &str =
    "Fatal error: application network permission was revoked";

fn restart_deadline_error() -> Error {
    Error::new(
        ErrorCode::NativeNotDispatched,
        "Codex app-server replacement timed out before input dispatch",
    )
}

/// Non-secret native identity retained for automatic-resume comparison. A
/// ChatGPT login proves its user and workspace; an adopted Responses route
/// carries only its frozen credential selector. Raw identities are never
/// retained: only an in-memory digest or a marker. The native CLI owns
/// sign-in; Swarm never inspects its credential files or starts a login.
#[derive(PartialEq, Eq)]
enum CodexPrincipal {
    ChatGpt(String),
    FrozenProxyKey,
}

fn account_fence_error() -> Error {
    Error::new(
        ErrorCode::NativeNotDispatched,
        "Codex provider Account differs from the retained Account. Restore that login or use an admitted route for the new Account.",
    )
    .with_where(eliot_core::api::harness::CODEX_ACCOUNT_FENCE_LOCATION)
}

fn account_unavailable_error() -> Error {
    Error::new(
        ErrorCode::NativeNotDispatched,
        "Codex automatic resume is waiting for proof of the retained provider Account",
    )
    .with_where("plugin.codex.restart.account_unavailable")
}

fn task_original_account_unproven() -> Error {
    Error::new(
        ErrorCode::NativeNotDispatched,
        "Codex did not retain proof of the provider Account that opened this Task session",
    )
    .with_where(eliot_core::api::harness::CODEX_ACCOUNT_FENCE_LOCATION)
}

fn chatgpt_principal(account: &Value) -> Option<CodexPrincipal> {
    let user = account["userId"]
        .as_str()
        .filter(|id| !id.trim().is_empty())?;
    let workspace = account
        .pointer("/workspaceRouting/chatgptAccountId")?
        .as_str()
        .filter(|id| !id.trim().is_empty())?;
    // Only an in-memory digest is retained. Do not retain display names or raw identities.
    Some(CodexPrincipal::ChatGpt(
        eliot_core::api::inference::sha256_hex(json!([user, workspace]).to_string().as_bytes()),
    ))
}

/// Prove the live native identity for automatic-resume comparison. A ChatGPT
/// route reads its non-secret digest via `account/read`; an adopted proxy
/// route carries its frozen selector marker. Preserve errors for replacement
/// callers. An initial launch may proceed without a retained proof.
async fn prove_current_principal(
    client: &NativeClient,
    route: &CodexRoute,
) -> Result<Option<CodexPrincipal>> {
    if !route.requires_chatgpt() {
        return Ok(match route {
            CodexRoute::Responses(binding) if binding.client_key_env_name.is_some() => {
                Some(CodexPrincipal::FrozenProxyKey)
            }
            _ => None,
        });
    }
    let deadline = Instant::now() + RPC_TIMEOUT;
    let mut retry = Retry::new(RetryOperation::SessionBinding);
    let account = loop {
        match client
            .call("account/read", json!({"refreshToken": false}), deadline)
            .await
        {
            Ok(account) => break account,
            Err(error)
                if error.failure_where.as_deref() == Some(WORKSPACE_ROUTING_TIMEOUT_LOCATION) =>
            {
                if !retry.wait(RetryFact::Idempotent, Some(deadline)).await {
                    return Err(error.with_code(ErrorCode::Timeout));
                }
            }
            Err(error) => return Err(error),
        }
    };
    if account
        .get("account")
        .and_then(|value| value.get("type"))
        .and_then(Value::as_str)
        != Some("chatgpt")
    {
        return Ok(None);
    }
    Ok(chatgpt_principal(&account))
}

/// Compare the retained provider Account against the replacement's proof
/// before an automatic resume. A store path stays the same when its
/// signed-in user or workspace changes, so scope and thread checks alone
/// cannot prove the Account. Only unequal proofs establish an Account change.
async fn prove_replacement_principal(
    native: &mut NativeProcess,
    route: &CodexRoute,
    retained: Option<&CodexPrincipal>,
) -> Result<CodexPrincipal> {
    let result = prove_current_principal(&native.client(), route)
        .await
        .and_then(|current| match (retained, current) {
            (Some(retained), Some(current)) if retained == &current => Ok(current),
            (Some(_), Some(_)) => Err(account_fence_error()),
            _ => Err(account_unavailable_error()),
        });
    if result.is_err() {
        native.terminate(true, Instant::now() + RPC_TIMEOUT).await?;
    }
    result
}

struct AgentDeadlineGuard {
    activity: watch::Sender<events::AgentDeadlineActivity>,
    dispatch_closed: watch::Receiver<bool>,
    worker: JoinHandle<Result<()>>,
}

impl Drop for AgentDeadlineGuard {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl AgentDeadlineGuard {
    fn begin_turn(&self, command_id: &str) -> Result<()> {
        if *self.dispatch_closed.borrow() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex Agent Runtime deadline closed dispatch",
            ));
        }
        if self.activity.send_if_modified(|activity| {
            if !matches!(activity, events::AgentDeadlineActivity::Idle) {
                return false;
            }
            *activity = events::AgentDeadlineActivity::Pending {
                command_id: command_id.to_owned(),
            };
            true
        }) {
            Ok(())
        } else {
            Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex Agent has an unresolved native turn",
            ))
        }
    }

    fn refuse_turn(&self, command_id: &str) {
        self.activity.send_if_modified(|activity| {
            if matches!(activity, events::AgentDeadlineActivity::Pending { command_id: pending, .. } if pending == command_id) {
                *activity = events::AgentDeadlineActivity::Idle;
                true
            } else {
                false
            }
        });
    }

    fn bind_turn(&self, command_id: &str, turn_id: &str) {
        self.activity.send_if_modified(|activity| {
            let events::AgentDeadlineActivity::Pending {
                command_id: pending,
            } = activity
            else {
                return false;
            };
            if pending != command_id {
                return false;
            }
            *activity = events::AgentDeadlineActivity::Turn {
                turn_id: turn_id.to_owned(),
            };
            true
        });
    }
}

fn unknown_send_result(
    session: &mut AgentSession,
    request_started_at: Instant,
    reason: &str,
) -> Result<Value> {
    session.phase = SessionPhase::Unknown;
    if session
        .events
        .status()
        .session_history_failure_at
        .is_some_and(|failure| failure > request_started_at)
    {
        return Ok(json!({
            "state": "unknown",
            "reason": reason,
            "native_session_failure": eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT,
        }));
    }
    Err(Error::new(ErrorCode::Unknown, reason))
}

struct TargetEnvironment {
    variables: Vec<(OsString, OsString)>,
    secrets: Vec<String>,
    metadata_secrets: Vec<String>,
}

struct NativeStartContext<'a> {
    route: &'a CodexRoute,
    store: &'a NativeStoreBinding,
    catalogue_digest: Option<&'a str>,
    metadata_secrets: &'a [String],
    resuming: bool,
    cyber_access_program: Option<CyberAccessProgram>,
}

/// Validated Codex start plan: every frozen-profile, workspace and launch
/// input the native-effect phases need, checked before any native I/O.
/// A refusal here is proven-no-effect: no child was spawned.
struct ValidatedStartPlan {
    resume_subject: Option<eliot_plugin::session::ResumeSubject>,
    route: CodexRoute,
    frozen_store: NativeStoreBinding,
    catalogue_digest: Option<String>,
    requested_model: Option<String>,
    daemon_model: Option<String>,
    requested_effort: Option<String>,
    cyber_access_program: Option<CyberAccessProgram>,
    collaboration_mode: Option<NativeCollaborationModeKind>,
    permissions: String,
    approval_policy: String,
    sandbox_mode: NativeSandboxMode,
    mcp_policy: McpPolicy,
    mcp_allow: Vec<String>,
    mcp_cloud_hostname: Option<String>,
    workspace: PathBuf,
    program: OsString,
    environment: Vec<(OsString, OsString)>,
    secrets: Vec<String>,
    metadata_secrets: Vec<String>,
    data_dir: PathBuf,
    swarm_executable: PathBuf,
    mcp_cwd: PathBuf,
    mcp_server_name: String,
    agent_mcp_url: Option<String>,
    provider_probe: bool,
    native_subagents: Option<String>,
    credential: String,
    profile: serde_json::Map<String, Value>,
}

/// Checked startup inputs kept alongside the owned session during a native
/// archive refusal. The daemon can address that same start attempt again.
struct PreparedThread {
    params: AgentStartParams,
    plan: ValidatedStartPlan,
    selected: SelectedModel,
}

impl PreparedThread {
    fn matches(&self, binding: &ArchivedResumeBinding) -> bool {
        self.params.agent_id == binding.agent_id
            && self.params.generation == binding.generation
            && self.params.command_id == binding.command_id
            && self
                .plan
                .resume_subject
                .as_ref()
                .is_some_and(|subject| subject.native_ref == binding.native_ref)
    }
}

struct SelectedModel {
    id: String,
    effort: Option<String>,
    catalogue_omits_model: bool,
}

fn agent_resume_params(
    plan: &ValidatedStartPlan,
    start: &AgentStartParams,
    model: &str,
    thread_id: &str,
    config: Option<NativeThreadConfigOverrides>,
) -> Result<Value> {
    serde_json::to_value(NativeThreadResumeParams {
        thread_id: thread_id.to_owned(),
        exclude_turns: true,
        model: Some(model.to_owned()),
        model_provider: Some(plan.route.provider().to_owned()),
        cwd: Some(plan.workspace.to_string_lossy().into_owned()),
        sandbox: Some(plan.sandbox_mode),
        approval_policy: Some(json!(plan.approval_policy)),
        developer_instructions: start.owner_rules.clone(),
        config,
    })
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Codex thread/resume params could not be encoded",
        )
    })
}

fn agent_settings_match(
    plan: &ValidatedStartPlan,
    readback: &ThreadStartReadback,
    model: &str,
    effort: Option<&str>,
) -> bool {
    plan.requested_model
        .as_deref()
        .is_none_or(|requested| readback.model == requested)
        && readback.model == model
        && readback.model_provider == plan.route.provider()
        && paths_equal(Path::new(&readback.cwd), &plan.workspace)
        && readback_approval_matches(&readback.approval_policy, &plan.approval_policy)
        && effort.is_none_or(|expected| {
            readback
                .reasoning_effort
                .as_deref()
                .is_none_or(|actual| actual == expected)
        })
}

/// Validate the frozen Codex start plan before any native I/O: resume
/// subject, source plan, profile, route, store binding, workspace, program
/// and launch environment. No child is spawned on this path.
fn validate_start_plan(
    params: &AgentStartParams,
    initialized: &Initialized,
) -> Result<ValidatedStartPlan> {
    if params.initial.is_some() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Codex start does not accept input; send it as a separate command",
        ));
    }
    let resume_subject = params
        .resume_from
        .as_ref()
        .map(|resume| {
            parse_resume_subject(
                resume,
                params.source_state.as_ref(),
                &params.agent_id,
                params.generation,
                "Codex",
            )
        })
        .transpose()
        .map_err(|mut error| {
            if error.code == ErrorCode::Unknown {
                error.code = ErrorCode::NativeReadback;
            }
            error
        })?;
    validate_source_plan(
        "Codex",
        &["session", "turn", "message", "tool", "request"],
        params.source_plan.as_ref(),
    )?;
    let frozen_profile = params
        .profile
        .as_ref()
        .ok_or_else(|| local_start_plan_profile_error("Codex requires a frozen profile object"))?;
    let profile = frozen_profile
        .as_object()
        .ok_or_else(|| local_start_plan_profile_error("Codex requires a frozen profile object"))?;
    if profile.get("harness").and_then(Value::as_str) != Some("codex") {
        return Err(local_start_plan_profile_error(
            "Codex plugin received a profile for another harness",
        ));
    }
    let route = CodexRoute::from_profile(frozen_profile)?;
    let frozen_store = frozen_store_binding(profile)?;
    let catalogue_digest = profile
        .get("native_launch_metadata")
        .and_then(|metadata| metadata.get("catalogue_digest"))
        .map(|digest| {
            digest
                .as_str()
                .filter(|digest| eliot_core::is_lowercase_hex(digest, 64))
                .map(str::to_owned)
                .ok_or_else(|| {
                    local_start_plan_profile_error("Codex frozen catalogue digest is malformed")
                })
        })
        .transpose()?;
    // The frozen profile's Codex fields decode once against the core
    // vocabulary; that decode is the boundary check.
    let fields: ProfileFields =
        serde_json::from_value(frozen_profile.clone()).map_err(|error| {
            local_start_plan_profile_error(format!("Codex frozen profile is invalid: {error}"))
        })?;
    let non_blank = |value: Option<String>| value.filter(|value| !value.trim().is_empty());
    let native_subagents = fields.native_subagents;
    // An omitted model selects the harness native default (`isDefault`)
    // at start; an explicit model must match exactly or fail honestly
    // with no substitution. Requested-absent stays null in readback.
    // The daemon carries its frozen choice separately in `daemon_model`,
    // so a model-less launch never becomes an explicit request.
    let requested_model = non_blank(fields.model);
    let daemon_model = non_blank(fields.daemon_model);
    // A caller request and a daemon freeze never name different models:
    // the freeze only fills an omitted request.
    if let (Some(requested), Some(frozen)) = (&requested_model, &daemon_model)
        && requested != frozen
    {
        return Err(local_start_plan_profile_error(
            "Codex frozen daemon model does not match the requested model",
        ));
    }
    let requested_effort = non_blank(fields.effort);
    let collaboration_mode = fields.collaboration_mode.map(|mode| match mode {
        CollaborationMode::Default => NativeCollaborationModeKind::Default,
        CollaborationMode::Plan => NativeCollaborationModeKind::Plan,
    });
    let sandbox_mode = match fields.permissions {
        SandboxPermissions::ReadOnly => NativeSandboxMode::ReadOnly,
        SandboxPermissions::WorkspaceWrite => NativeSandboxMode::WorkspaceWrite,
        SandboxPermissions::DangerFullAccess => NativeSandboxMode::DangerFullAccess,
    };
    let permissions = fields.permissions.as_str().to_owned();
    let approval_policy = fields.approval_policy.as_str().to_owned();
    let (mcp_policy, mcp_allow) = policy_from_profile(profile)?;
    let mcp_cloud_hostname = cloud_hostname_from_profile(profile);
    let provider_probe =
        profile.get(eliot_core::PROVIDER_PROBE_LAUNCH_ARG) == Some(&Value::Bool(true));
    if provider_probe
        && (resume_subject.is_some()
            || permissions != "read-only"
            || approval_policy != "never"
            || native_subagents.as_deref() != Some("deny")
            || mcp_policy != McpPolicy::Minimal
            || !mcp_allow.is_empty())
    {
        return Err(local_start_plan_profile_error(
            "Codex provider probe permissions are invalid",
        ));
    }
    let workspace = params
        .workspace
        .as_deref()
        .filter(|path| !path.trim().is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| local_start_plan_profile_error("Codex requires an existing workspace"))?;
    if !workspace.is_dir() {
        return Err(local_start_plan_profile_error(
            "Codex workspace must be an existing directory",
        ));
    }
    let program = profile
        .get("cmd")
        .map(|value| {
            value
                .as_str()
                .filter(|program| !program.trim().is_empty())
                .map(OsString::from)
                .ok_or_else(|| {
                    local_start_plan_profile_error("Codex profile cmd must be one executable path")
                })
        })
        .transpose()?
        .unwrap_or_else(|| OsString::from("codex"));
    let TargetEnvironment {
        variables: mut environment,
        mut secrets,
        mut metadata_secrets,
    } = target_environment(params.target_environment.as_ref(), profile.get("pass_env"))?;
    let agent_mcp_url = if !provider_probe {
        let mcp_environment = eliot_plugin::session::agent_mcp_environment(
            params.mcp_environment.as_ref(),
            params.target_environment.as_ref(),
            params.pass_agent_identity_to_shell,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        secrets.extend(mcp_environment.secrets);
        eliot_plugin::native_cli::shared_agent_mcp_url(
            params.agent_mcp_url.as_deref(),
            &environment,
        )?
        .map(str::to_owned)
    } else {
        None
    };
    if provider_probe {
        environment.retain(|(name, _)| {
            !name
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("ELIOT_AGENT_")
        });
    }
    route.capture_client_secret(&environment, &mut secrets, &mut metadata_secrets, true)?;
    secrets.push(initialized.credential.clone());
    metadata_secrets.push(initialized.credential.clone());
    // Provider probes carry only this root in mcp_environment; managed
    // Agent credentials are absent from that scoped input.
    let data_dir = params
        .mcp_environment
        .as_ref()
        .and_then(Value::as_object)
        .and_then(|environment| environment.get("ELIOT_HOME"))
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute() && path.is_dir())
        .ok_or_else(|| {
            local_start_plan_profile_error(
                "Codex Agent MCP requires an absolute owned Eliot data directory",
            )
        })?;
    let swarm_executable = std::env::current_exe().map_err(|_| {
        Error::new(
            ErrorCode::PlatformIo,
            "active Swarm executable could not be resolved for the Codex Agent MCP",
        )
    })?;
    let mcp_cwd = std::fs::canonicalize(&workspace).map_err(|_| {
        local_start_plan_profile_error(
            "Codex Agent workspace could not be resolved for its MCP cwd",
        )
    })?;
    let start_command = ulid::Ulid::from_string(&params.command_id)
        .map_err(|_| Error::new(ErrorCode::Invalid, "Codex start command id is not a ULID"))?
        .to_string()
        .to_ascii_lowercase();
    let mcp_server_name = format!("eliot_swarm_{start_command}");
    Ok(ValidatedStartPlan {
        resume_subject,
        route,
        frozen_store,
        catalogue_digest,
        requested_model,
        daemon_model,
        requested_effort,
        cyber_access_program: profile_cyber_access_program(profile.get("cyber_access_program"))?,
        collaboration_mode,
        permissions,
        approval_policy,
        sandbox_mode,
        mcp_policy,
        mcp_allow,
        mcp_cloud_hostname,
        workspace,
        program,
        environment,
        secrets,
        metadata_secrets,
        data_dir,
        swarm_executable,
        mcp_cwd,

        mcp_server_name,
        agent_mcp_url,
        provider_probe,
        native_subagents,
        credential: initialized.credential.clone(),
        profile: profile.clone(),
    })
}

fn local_start_plan_profile_error(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::ProfileError, message).with_origin(
        eliot_core::FailureOrigin::Swarm,
        "local Codex start-plan validation",
    )
}

/// Apply Codex MCP policy without adding the Agent-scoped Swarm MCP server or
/// any Agent identity variables to a TaskAttempt's native process.
fn task_args_with_mcp_disables(
    mut args: Vec<OsString>,
    servers: &[crate::mcp::EffectiveMcpServer],
    plugins: &[String],
    project_doc_max_bytes: Option<u64>,
) -> Result<Vec<OsString>> {
    let mut overrides = Vec::new();
    if let Some(limit) = project_doc_max_bytes {
        push_task_override(&mut overrides, "project_doc_max_bytes", limit.to_string());
    }
    for plugin in plugins {
        if !crate::mcp::is_suppressible_plugin_id(plugin) {
            return Err(local_start_plan_profile_error(
                "Codex Task cannot suppress a native plugin whose id is not addressable",
            ));
        }
        push_task_override(
            &mut overrides,
            &format!("plugins.{plugin}.enabled"),
            "false".to_owned(),
        );
    }
    for server in servers {
        if !crate::mcp::is_addressable_override_name(&server.name) {
            return Err(local_start_plan_profile_error(
                "Codex Task cannot suppress a native server whose name is not addressable",
            ));
        }
        if let Some(command) = &server.command {
            push_task_override(
                &mut overrides,
                &format!("mcp_servers.{}.command", server.name),
                toml_string(command)?,
            );
        }
        if let Some(url) = &server.url {
            push_task_override(
                &mut overrides,
                &format!("mcp_servers.{}.url", server.name),
                toml_string(url)?,
            );
        }
        if server.command.is_none() && server.url.is_none() {
            return Err(local_start_plan_profile_error(
                "Codex Task cannot suppress a native server without a usable transport",
            ));
        }
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{}.enabled", server.name),
            "false".to_owned(),
        );
    }
    let position = args
        .iter()
        .position(|arg| arg == OsStr::new("app-server"))
        .ok_or_else(|| local_start_plan_profile_error("Codex app-server route is unavailable"))?;
    args.splice(position..position, overrides);
    Ok(args)
}

fn push_task_override(args: &mut Vec<OsString>, key: &str, value: String) {
    args.push(OsString::from("-c"));
    args.push(OsString::from(format!("{key}={value}")));
}

async fn wait_task_events(actor: Option<&mut JoinHandle<Result<()>>>) -> Result<()> {
    match actor {
        Some(actor) => actor.await.map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Task fact source exited without a result",
            )
        })?,
        None => std::future::pending().await,
    }
}

async fn wait_agent_deadlines(guard: Option<&mut AgentDeadlineGuard>) -> Result<()> {
    match guard {
        Some(guard) => (&mut guard.worker).await.map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Codex Agent deadline worker exited without a result",
            )
        })?,
        None => std::future::pending().await,
    }
}

async fn drain_agent_runtime(session: &mut AgentSession) -> Result<()> {
    eliot_plugin::native_lifecycle::drain_native_exit(&mut session.native.transport, async {
        session.events.drain_native().await?;
        session.events.close().await;
        Ok(())
    })
    .await
}

async fn retire_agent_runtime(session: &mut AgentSession) -> Result<()> {
    session
        .native
        .terminate(true, Instant::now() + RPC_TIMEOUT)
        .await?;
    drain_agent_runtime(session).await
}

async fn serve_task_facts(
    frames: NativeFrameReceiver<NativeFrame>,
    stream: watch::Receiver<StreamState>,
    native: NativeClient,
    thread_id: String,
    turns: watch::Receiver<TaskEventTurn>,
    source: std::sync::Arc<TaskFactSink>,
    hooks: Option<TaskHooks>,
) -> Result<()> {
    let available = source.retained.subscribe();
    let observe = async {
        let result =
            observe_task_facts(frames, stream, native, thread_id, turns, &source, hooks).await;
        source.retained.send_replace(true);
        result
    };
    tokio::try_join!(observe, source.publish(available)).map(|_| ())
}

async fn observe_task_facts(
    mut frames: NativeFrameReceiver<NativeFrame>,
    mut stream: watch::Receiver<StreamState>,
    native: NativeClient,
    thread_id: String,
    mut turns: watch::Receiver<TaskEventTurn>,
    source: &TaskFactSink,
    mut hooks: Option<TaskHooks>,
) -> Result<()> {
    let mut daemon = source.runtime.daemon_peer.clone();
    let mut lost_at = None;
    let mut daemon_expired = false;
    // A notification may precede the turn/start response. Hold it while the
    // exact turn ID is unknown and release it only after binding succeeds.
    let mut pending: VecDeque<(TaskNotification, usize)> = VecDeque::new();
    let mut pending_bytes = 0_usize;
    let mut fact_state: Option<events::TaskFactState> = None;
    let mut bound_turn: Option<(CommandScope, String)> = None;
    let mut previous_terminal = None;
    let mut child_usage = events::TaskChildUsageTracker::new(thread_id.clone());
    let mut parent_binding: Option<TaskParentTurnBinding> = None;
    let mut overflowed = false;
    // A full pre-bind buffer drops later facts; the bound turn's terminal
    // then comes from native readback, as after a transport overflow.
    let mut prebind_gap = false;
    let mut prebind_usage_incomplete = false;
    let mut turn_readback = false;
    let mut next_terminal_probe = Instant::now();
    loop {
        overflowed |= *stream.borrow_and_update() == StreamState::Overflow;
        let turn = turns.borrow_and_update().clone();
        if let TaskEventTurn::Bound {
            scope,
            turn_id,
            started_at,
            ..
        } = &turn
        {
            if bound_turn
                .as_ref()
                .is_none_or(|(bound_scope, bound_id)| bound_scope != scope || bound_id != turn_id)
            {
                if let (Some((scope, turn_id)), Some(state)) =
                    (bound_turn.take(), fact_state.take())
                    && state.terminal
                {
                    previous_terminal = Some((scope, turn_id, state));
                }
                bound_turn = Some((scope.clone(), turn_id.clone()));
                turn_readback = false;
                fact_state = Some(events::TaskFactState::new(*started_at));
                parent_binding = Some(TaskParentTurnBinding {
                    scope: scope.clone(),
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    started_retained: false,
                });
            }
            let facts = fact_state.as_mut().expect("task fact state initialized");
            if !facts.terminal {
                facts.usage_incomplete |= overflowed || prebind_usage_incomplete;
            }
            prebind_usage_incomplete = false;
            while let Some((frame, _)) = pending.pop_front() {
                let (pending_method, pending_params, _) = &frame;
                pulse_task_progress(
                    source,
                    scope,
                    turn_id,
                    &thread_id,
                    pending_method,
                    pending_params,
                );
                retain_task_notification(
                    source,
                    scope,
                    (&thread_id, turn_id),
                    facts,
                    hooks.as_mut(),
                    frame.clone(),
                )
                .await?;
                if let Some(parent_binding) = parent_binding.as_mut() {
                    track_task_child_binding(
                        source,
                        &native,
                        &mut child_usage,
                        parent_binding,
                        pending_method,
                        pending_params,
                    )
                    .await?;
                }
            }
            pending_bytes = 0;
            turn_readback |= std::mem::take(&mut prebind_gap);
        } else if matches!(&turn, TaskEventTurn::Idle) {
            pending.clear();
            pending_bytes = 0;
            prebind_gap = false;
            prebind_usage_incomplete = false;
        }
        let now = events::task_clock_now()?;
        let connected = daemon.borrow_and_update().is_some();
        if !connected && lost_at.is_none() {
            lost_at = Some(now);
        }
        let active = match &turn {
            TaskEventTurn::Idle => false,
            TaskEventTurn::Pending => true,
            TaskEventTurn::Bound { .. } => fact_state.as_ref().is_some_and(|facts| !facts.terminal),
        };
        let mut daemon_wait = lost_at
            .map(|at| runtime_deadline_left(at, now, source.runtime.limits.daemon_loss_ms))
            .transpose()?;
        if !daemon_expired && daemon_wait == Some(0) {
            daemon_expired = true;
            source.runtime.deadline_dispatch_closed.send_replace(true);
        }
        if connected && !daemon_expired {
            lost_at = None;
            daemon_wait = None;
        }
        let daemon_wait = daemon_wait.filter(|_| !active || !daemon_expired);
        if daemon_wait == Some(0) {
            let (scope, turn_id) = match &turn {
                TaskEventTurn::Bound { scope, turn_id, .. } => (scope, Some(turn_id.as_str())),
                _ => (&source.runtime.scope, None),
            };
            source
                .retain_deadline(scope, turn_id, "daemon_loss", None)
                .await?;
            return Ok(());
        }
        let wake = daemon_wait
            .map(|remaining| {
                Instant::now()
                    .checked_add(Duration::from_millis(remaining))
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Invalid,
                            "Task daemon-loss deadline is outside the local timer range",
                        )
                    })
            })
            .transpose()?;
        // Overflow keeps replies flowing but drops all further notifications.
        // Consume the queued prefix first so live terminal facts keep priority.
        let terminal_probe = ((overflowed || turn_readback)
            && active
            && matches!(turn, TaskEventTurn::Bound { .. })
            && frames.is_empty()
            && !frames.is_closed())
        .then_some(next_terminal_probe);
        let frame = tokio::select! {
            biased;
            result = turns.changed() => {
                if result.is_err() {
                    return Ok(());
                }
                continue;
            }
            changed = daemon.changed(), if !daemon_expired => {
                changed.map_err(|_| Error::new(ErrorCode::TransportClosed, "Task daemon connection monitor closed"))?;
                continue;
            }
            () = eliot_plugin::retry::wait_until(wake) => continue,
            Ok(()) = stream.changed(), if !overflowed => continue,
            () = eliot_plugin::retry::wait_until(terminal_probe) => {
                let TaskEventTurn::Bound { scope, turn_id, .. } = &turn else {
                    unreachable!("terminal readback requires a bound turn");
                };
                let until = Instant::now() + TASK_TERMINAL_READBACK_INTERVAL;
                if let Ok(Some(turn)) = find_owned_turn(&native, &thread_id, turn_id, until).await
                    && matches!(turn["status"].as_str(), Some("completed" | "failed" | "interrupted"))
                {
                    retain_task_notification(
                        source,
                        scope,
                        (&thread_id, turn_id),
                        fact_state.as_mut().expect("task fact state initialized"),
                        None,
                        ("turn/completed".to_owned(), json!({"threadId":thread_id,"turn":turn}), None),
                    )
                    .await?;
                }
                next_terminal_probe = Instant::now() + TASK_TERMINAL_READBACK_INTERVAL;
                continue;
            }
            frame = frames.recv() => frame,
        };
        let Some(frame) = frame else {
            return if pending.is_empty() {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "Task native turn closed before fact binding",
                ))
            };
        };
        let (method, params, gap) = match frame {
            NativeFrame::Request { id, method, params } => {
                let response = match method.as_str() {
                    "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                        json!({"decision": "decline"})
                    }
                    "item/tool/requestUserInput" => {
                        let answers = params
                            .get("questions")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                            .filter_map(|question| question.get("id").and_then(Value::as_str))
                            .map(|id| (id.to_owned(), json!({"answers": []})))
                            .collect::<serde_json::Map<_, _>>();
                        json!({"answers": answers})
                    }
                    _ => json!({}),
                };
                native
                    .reply_server_request(id, response, Instant::now() + RPC_TIMEOUT)
                    .await?;
                continue;
            }
            NativeFrame::Notification { method, params } => (method, params, false),
            NativeFrame::BestEffortNotification {
                method,
                params,
                gap,
            } => (method, params, gap),
        };
        if let TaskEventTurn::Bound { scope, turn_id, .. } = &turn {
            pulse_task_progress(source, scope, turn_id, &thread_id, &method, &params);
        }
        if method == "hook/completed" {
            if let Some(hooks) = hooks.as_mut() {
                match &turn {
                    TaskEventTurn::Pending => hooks.observe(&params, &thread_id, None),
                    TaskEventTurn::Bound { turn_id, .. }
                        if fact_state.as_ref().is_some_and(|facts| !facts.terminal) =>
                    {
                        hooks.observe(&params, &thread_id, Some(turn_id));
                    }
                    _ => {}
                }
            }
            continue;
        }
        if !matches!(
            method.as_str(),
            "turn/started"
                | "turn/completed"
                | "item/started"
                | "item/completed"
                | "thread/tokenUsage/updated"
                | "model/rerouted"
                | "error"
        ) {
            continue;
        }
        if gap {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task native fact stream has a gap",
            ));
        }
        let observed_at = matches!(method.as_str(), "turn/completed" | "item/started")
            .then(events::task_clock_now)
            .transpose()?;
        let observed_thread = params
            .get("threadId")
            .or_else(|| params.pointer("/thread/id"))
            .and_then(Value::as_str);
        if let Some(child_thread) = observed_thread.filter(|id| *id != thread_id) {
            retain_task_child_observation(
                source,
                &native,
                &mut child_usage,
                vec![events::TaskChildFrame {
                    thread: child_thread.to_owned(),
                    method,
                    params,
                }],
            )
            .await?;
            continue;
        }
        if method == "thread/tokenUsage/updated" && params["threadId"] == thread_id {
            let observed_turn = params["turnId"].as_str();
            let original = match (bound_turn.as_ref(), fact_state.as_mut()) {
                (Some((scope, id)), Some(state))
                    if state.terminal && observed_turn == Some(id.as_str()) =>
                {
                    Some((scope, id.as_str(), state))
                }
                _ => previous_terminal.as_mut().and_then(|(scope, id, state)| {
                    (observed_turn == Some(id.as_str())).then_some((&*scope, id.as_str(), state))
                }),
            };
            if let Some((scope, id, state)) = original {
                retain_task_notification(
                    source,
                    scope,
                    (&thread_id, id),
                    state,
                    None,
                    (method, params, observed_at),
                )
                .await?;
                continue;
            }
        }
        match turn {
            TaskEventTurn::Idle => {}
            TaskEventTurn::Pending => {
                let bytes = serde_json::to_vec(&params)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task native fact could not be encoded",
                        )
                    })?
                    .len();
                let structural = events::is_structural_frame(&method);
                if structural {
                    while !task_prebind_has_room(pending.len(), pending_bytes, bytes) {
                        let Some(index) = pending
                            .iter()
                            .position(|((method, _, _), _)| !events::is_structural_frame(method))
                        else {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "Task native structural facts exceeded the pre-bind buffer",
                            ));
                        };
                        let ((dropped, _, _), size) = pending.remove(index).expect("pending index");
                        pending_bytes -= size;
                        prebind_gap = true;
                        prebind_usage_incomplete |= dropped == "thread/tokenUsage/updated";
                    }
                }
                if task_prebind_has_room(pending.len(), pending_bytes, bytes) {
                    pending_bytes += bytes;
                    pending.push_back(((method, params, observed_at), bytes));
                } else {
                    prebind_gap = true;
                    prebind_usage_incomplete |= method == "thread/tokenUsage/updated";
                }
            }
            TaskEventTurn::Bound {
                ref scope,
                ref turn_id,
                ..
            } => {
                let method_for_child = method.clone();
                let params_for_child = params.clone();
                retain_task_notification(
                    source,
                    scope,
                    (&thread_id, turn_id),
                    fact_state.as_mut().expect("task fact state initialized"),
                    hooks.as_mut(),
                    (method, params, observed_at),
                )
                .await?;
                if let Some(parent_binding) = parent_binding.as_mut() {
                    track_task_child_binding(
                        source,
                        &native,
                        &mut child_usage,
                        parent_binding,
                        &method_for_child,
                        &params_for_child,
                    )
                    .await?;
                }
            }
        }
    }
}

type TaskNotification = (String, Value, Option<events::TaskClock>);

fn task_prebind_has_room(frames: usize, bytes: usize, incoming: usize) -> bool {
    frames < 128 && bytes.saturating_add(incoming) <= eliot_core::limits::MAX_SOURCE_BATCH_BYTES
}

fn pulse_task_progress(
    source: &TaskFactSink,
    scope: &CommandScope,
    turn_id: &str,
    thread_id: &str,
    method: &str,
    params: &Value,
) {
    if method == "turn/completed"
        || params.get("threadId").and_then(Value::as_str) != Some(thread_id)
        || params.get("turnId").and_then(Value::as_str) != Some(turn_id)
    {
        return;
    }
    let Some(peer) = source.runtime.daemon_peer.borrow().clone() else {
        return;
    };
    let Ok(scope) = serde_json::to_value(scope) else {
        return;
    };
    source
        .runtime
        .progress
        .pulse(Some(peer), turn_id, &source.credential, Some(scope));
}

fn runtime_deadline_left(
    started: events::TaskClock,
    now: events::TaskClock,
    limit_ms: u64,
) -> Result<u64> {
    let elapsed = events::task_active_elapsed_ms(started, now)
        .ok_or_else(|| Error::new(ErrorCode::Unknown, "Active Runtime clock regressed"))?;
    Ok(limit_ms.saturating_sub(elapsed))
}

async fn watch_agent_runtime(
    limits: RuntimeDeadlines,
    start_op_id: String,
    journal: eliot_plugin::peer::journal::Journal,
    mut activity: watch::Receiver<events::AgentDeadlineActivity>,
    mut daemon: watch::Receiver<Option<PeerClient>>,
    dispatch_closed: &watch::Sender<bool>,
) -> Result<()> {
    use events::AgentDeadlineActivity::Idle;

    let mut lost_at = None;
    let mut daemon_expired = false;
    let mut retirement_planned = false;
    loop {
        let now = events::task_clock_now()?;
        let current = activity.borrow_and_update().clone();
        let connected = daemon.borrow_and_update().is_some();
        if !connected && lost_at.is_none() {
            lost_at = Some(now);
        }
        let mut daemon_wait = lost_at
            .map(|at| runtime_deadline_left(at, now, limits.daemon_loss_ms))
            .transpose()?;
        if daemon_wait == Some(0) {
            daemon_expired = true;
            dispatch_closed.send_replace(true);
        } else if connected && !daemon_expired {
            lost_at = None;
            daemon_wait = None;
        }
        if daemon_expired && matches!(current, Idle) {
            if !retirement_planned {
                record_agent_runtime_intent(
                    &journal,
                    &start_op_id,
                    "runtime.deadline.daemon_loss",
                    &json!({}),
                )
                .await?;
                retirement_planned = true;
            }
            if matches!(&*activity.borrow(), Idle) {
                return Ok(());
            }
            continue;
        }
        let wait = daemon_wait.filter(|_| !daemon_expired);
        let wake = wait
            .map(|remaining| {
                Instant::now()
                    .checked_add(Duration::from_millis(remaining))
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Invalid,
                            "Agent Runtime daemon-loss bound is outside the local timer range",
                        )
                    })
            })
            .transpose()?;
        tokio::select! {
            changed = activity.changed() => changed.map_err(|_| Error::new(ErrorCode::Unknown, "Codex Agent activity source closed"))?,
            changed = daemon.changed(), if !daemon_expired => changed.map_err(runtime_connection_closed)?,
            () = eliot_plugin::retry::wait_until(wake) => {},
        }
    }
}

async fn record_agent_runtime_intent(
    journal: &eliot_plugin::peer::journal::Journal,
    op_id: &str,
    method: &str,
    params: &Value,
) -> Result<()> {
    tokio::time::timeout(
        RPC_TIMEOUT,
        journal.begin(op_id.to_owned(), None, method, params),
    )
    .await
    .map_err(|_| {
        Error::new(
            ErrorCode::PlatformIo,
            "Codex Agent could not establish a durable deadline intent",
        )
    })?
}

async fn retain_task_notification(
    source: &TaskFactSink,
    scope: &CommandScope,
    binding: (&str, &str),
    fact_state: &mut events::TaskFactState,
    mut hooks: Option<&mut TaskHooks>,
    frame: TaskNotification,
) -> Result<()> {
    let (thread_id, turn_id) = binding;
    let (method, params, observed_at) = frame;
    if let Some(hooks) = hooks.as_mut()
        && method == "item/completed"
        && params["threadId"] == thread_id
        && params["turnId"] == turn_id
        && params["item"]["type"] == "contextCompaction"
        && !fact_state.terminal
    {
        hooks.compacted();
    }
    if let Some(mut event) = events::task_native_fact(
        fact_state,
        &method,
        &params,
        thread_id,
        turn_id,
        observed_at,
        &source.runtime.secrets,
    )? {
        if event.kind == "turn.completed"
            && params["turn"]["status"] == "failed"
            && params["turn"]["error"]["message"].as_str().map(str::trim)
                == Some(NETWORK_PERMISSION_REVOKED)
        {
            source.runtime.network_permission_revoked.send_replace(true);
        }
        if event.kind == "turn.completed"
            && let Some(hooks) = hooks
        {
            let completed = event.data["native_status"] == "completed";
            event.data["task_hook_diagnostics"] = hooks.finish_turn(turn_id, completed);
        }
        source.retain(scope, event).await?;
    }
    Ok(())
}

async fn track_task_child_binding(
    source: &TaskFactSink,
    native: &NativeClient,
    tracker: &mut events::TaskChildUsageTracker,
    parent: &mut TaskParentTurnBinding,
    method: &str,
    params: &Value,
) -> Result<()> {
    if matches!(method, "turn/started" | "turn/completed")
        && params.get("threadId").and_then(Value::as_str) == Some(parent.thread_id.as_str())
        && params.pointer("/turn/id").and_then(Value::as_str) == Some(parent.turn_id.as_str())
    {
        parent.started_retained = true;
    }
    if !parent.started_retained {
        return Ok(());
    }
    let released = tracker.confirm_spawn(
        &parent.thread_id,
        &parent.turn_id,
        (&parent.scope, &parent.turn_id),
        method,
        params,
    );
    retain_task_child_observation(source, native, tracker, released).await
}

async fn retain_task_child_observation(
    source: &TaskFactSink,
    native: &NativeClient,
    tracker: &mut events::TaskChildUsageTracker,
    frames: Vec<events::TaskChildFrame>,
) -> Result<()> {
    let mut pending = VecDeque::from(frames);
    while let Some(frame) = pending.pop_front() {
        pending.extend(tracker.confirm_descendants(&frame));
        let events::TaskChildFrame {
            thread,
            method,
            params,
        } = frame;
        let Some(mut event) = tracker.observe(&thread, &method, params)? else {
            continue;
        };
        if method == "turn/completed"
            && event.data.get("effective_model").is_none()
            && let Some(turn) = event.data["child_turn_id"].as_str()
            && let Some(model) = events::read_child_turn_model(
                native,
                &source.runtime.codex_home,
                &thread,
                &thread,
                turn,
                &source.runtime.model_secrets,
            )
            .await
            && let Some(updated) = tracker.set_model_readback(&thread, turn, model)?
        {
            event = updated;
        }
        if let Some(scope) = tracker.scope(&thread) {
            source.retain(scope, event).await?;
        }
    }
    Ok(())
}
impl TaskFactSink {
    async fn retain_correction_receipt(
        &self,
        scope: &CommandScope,
        corrections: Option<&eliot_core::TaskInputCorrections>,
        turn_id: &str,
    ) -> Result<()> {
        if let Some(input) = corrections {
            self.retain(scope, eliot_core::NativeEvent {
                kind: "turn.notice".to_owned(),
                native_id: input.native_id(),
                data: json!({"code":"task_correction_receipt", "input":input, "turn_id":turn_id}),
                ts: None,
            }).await?;
        }
        Ok(())
    }

    async fn begin_interrupt(&self, operation: &str, rev: i64, params: &Value) -> Result<bool> {
        let recorded = tokio::time::timeout(
            RPC_TIMEOUT,
            self.runtime
                .journal
                .begin_task_interrupt(operation.to_owned(), rev, params),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "Task Runtime could not establish a durable interrupt intent",
            )
        })?;
        match recorded {
            Ok(send) => Ok(send),
            Err(error) => Err(self.report_journal_error(error).await),
        }
    }

    async fn retain_deadline(
        &self,
        scope: &CommandScope,
        turn: Option<&str>,
        reason: &str,
        tool: Option<&str>,
    ) -> Result<String> {
        let id = eliot_core::api::inference::sha256_hex(
            format!(
                "task-deadline\0{}\0{}\0{reason}\0{}",
                scope.op_id,
                turn.unwrap_or_default(),
                tool.unwrap_or_default()
            )
            .as_bytes(),
        );
        self.retain(scope, eliot_core::NativeEvent {
            kind: "turn.notice".to_owned(),
            native_id: id.clone(),
            data: json!({"code":"runtime_deadline", "deadline":reason, "turn_id":turn,"item_id":tool}),
            ts: None,
        }).await?;
        Ok(id)
    }

    async fn retain(&self, scope: &CommandScope, mut event: eliot_core::NativeEvent) -> Result<()> {
        self.runtime.secrets.redact_values(&mut event.data);
        if self.runtime.secrets.contains_native_key(&event.data)
            || self
                .runtime
                .secrets
                .contains_native_secret(&event.native_id)
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task native fact has a secret source binding",
            ));
        }
        let batch_id = eliot_core::api::inference::sha256_hex(
            format!("{}\0{}", scope.op_id, event.native_id).as_bytes(),
        );
        let batch = TaskSourceBatch {
            scope: scope.clone(),
            batch_id,
            cursor: Some(event.native_id.clone()),
            events: vec![event],
        };
        let retained = tokio::time::timeout(
            RPC_TIMEOUT,
            self.sink.retain_task(batch, &self.runtime.journal),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "Task Runtime source journal did not confirm storage before the deadline",
            )
        })?;
        if let Err(error) = retained {
            return Err(self.report_journal_error(error).await);
        }
        self.retained.send_replace(false);
        Ok(())
    }

    async fn report_journal_error(&self, error: Error) -> Error {
        self.runtime.deadline_dispatch_closed.send_replace(true);
        let peer = self.runtime.daemon_peer.borrow().clone();
        if error.failure_where.as_deref() == Some(eliot_plugin::peer::journal::CAPACITY_LOCATION)
            && let Some(peer) = peer
        {
            let _ = peer
                .call(
                    eliot_plugin::peer::journal::CAPACITY_REPORT,
                    json!({"credential": self.credential}),
                    Instant::now() + RPC_TIMEOUT,
                )
                .await;
        }
        error
    }

    async fn publish(&self, mut retained: watch::Receiver<bool>) -> Result<()> {
        let mut connection = self.runtime.daemon_peer.clone();
        loop {
            let peer = connection.borrow_and_update().clone();
            if let Some(peer) = peer {
                let sink = eliot_plugin::CommitSink::new(peer, self.credential.clone());
                let delivered = tokio::select! {
                    biased;
                    changed = connection.changed() => {
                        changed.map_err(runtime_connection_closed)?;
                        continue;
                    }
                    result = self.publish_connected(&sink, &mut retained) => result?,
                };
                if delivered {
                    return Ok(());
                }
            }
            // Reoffer the same frame only to the next authenticated attachment.
            tokio::select! {
                changed = connection.changed() => changed.map_err(runtime_connection_closed)?,
                _ = retained.wait_for(|finished| *finished) => return Ok(()),
            }
        }
    }

    async fn publish_connected(
        &self,
        sink: &eliot_plugin::CommitSink,
        retained: &mut watch::Receiver<bool>,
    ) -> Result<bool> {
        let journal = &self.runtime.journal;
        loop {
            let finished = *retained.borrow_and_update();
            for (frame, digest, batch) in journal.pending().await? {
                let eliot_plugin::peer::journal::Batch::Task(batch) = batch else {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task journal contains a different source",
                    ));
                };
                let terminal = batch
                    .events
                    .iter()
                    .enumerate()
                    .find(|(_, event)| event.kind == "turn.completed")
                    .and_then(|(index, event)| {
                        Some((index, event.data["turn_id"].as_str()?.to_owned()))
                    });
                let ack = match sink
                    .publish_retained_task(
                        batch,
                        frame,
                        digest,
                        journal,
                        Instant::now() + RPC_TIMEOUT,
                    )
                    .await
                {
                    Ok(ack) => ack,
                    Err(error)
                        if (error.code == ErrorCode::Unknown && sink.peer_retired())
                            || matches!(
                                error.code,
                                ErrorCode::TransportClosed | ErrorCode::TransportWrite
                            ) =>
                    {
                        return Ok(false);
                    }
                    Err(error) => return Err(self.report_journal_error(error).await),
                };
                if let Some((index, turn_id)) = terminal
                    && ack.first_seq > 0
                    && !ack.refused_native_fields.contains(&index)
                {
                    self.runtime.completed_turn.send_replace(Some(turn_id));
                }
            }
            if finished {
                return Ok(true);
            }
            retained.changed().await.map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Task source journal notification closed",
                )
            })?;
        }
    }
}

fn runtime_connection_closed(_: watch::error::RecvError) -> Error {
    Error::new(
        ErrorCode::TransportClosed,
        "Codex daemon connection monitor closed",
    )
}

fn toml_string(value: &str) -> Result<String> {
    serde_json::to_string(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Codex Task override could not be encoded",
        )
    })
}

pub(crate) async fn run() -> Result<()> {
    let peer = Peer::stdio();
    let client = peer.client();
    let (request_tx, requests) = mpsc::channel(16);
    let (daemon_attachment, daemon_peer) = watch::channel(Some(client));
    let reader_attachment = daemon_attachment.clone();
    let reader = tokio::spawn(async move {
        peer.forward_requests(request_tx).await;
        reader_attachment.send_replace(None);
    });
    let result = run_attached(None, requests, daemon_peer, Some(daemon_attachment)).await;
    reader.abort();
    let _ = reader.await;
    result
}

pub(crate) async fn run_attached(
    binding: Option<eliot_plugin::peer::journal::Binding>,
    mut requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    daemon_peer: watch::Receiver<Option<PeerClient>>,
    stdio_attachment: Option<watch::Sender<Option<PeerClient>>>,
) -> Result<()> {
    let detached = binding.is_some();
    let mut plugin = CodexPlugin {
        daemon_peer: Some(daemon_peer.clone()),
        detached,
        ..Default::default()
    };
    let mut completed_shutdown = false;
    let mut native_endpoint_retired = false;
    let mut native_retirement = Ok(());
    let mut live_ticks = interval(LIVE_POLL_INTERVAL);
    live_ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut pending_request = None;
    let mut original_start = None;
    let initial_start_deadline = detached.then(|| Instant::now() + Duration::from_secs(60));
    loop {
        let had_task_session = plugin.task_session.is_some();
        let request = if let Some(request) = pending_request.take() {
            Some(request)
        } else {
            let (agent_transport, agent_deadlines) = plugin
                .session
                .as_mut()
                .map(|session| (&mut session.native.transport, session.deadlines.as_mut()))
                .unzip();
            let (task_transport, task_events) = plugin
                .task_session
                .as_mut()
                .map(|session| (&mut session.native.transport, session.event_actor.as_mut()))
                .unzip();
            tokio::select! {
                biased;
                () = eliot_plugin::native_lifecycle::wait_for_native_exit(
                    agent_transport
                ) => {
                    if let Some(session) = plugin.session.as_mut() {
                        native_retirement = drain_agent_runtime(session).await;
                    }
                    native_endpoint_retired = true;
                    break;
                }
                result = wait_agent_deadlines(agent_deadlines.flatten()) => {
                    if let Some(session) = plugin.session.as_mut() {
                        let stopped = retire_agent_runtime(session).await;
                        native_retirement = result.and(stopped);
                    }
                    native_endpoint_retired = true;
                    break;
                }
                () = eliot_plugin::native_lifecycle::wait_for_native_exit(
                    task_transport
                ) => {
                    if let Some(mut session) = plugin.task_session.take()
                        && let Some(actor) = session.event_actor.as_mut()
                    {
                        native_retirement = eliot_plugin::native_lifecycle::drain_native_exit(
                            &mut session.native.transport,
                            wait_task_events(Some(actor)),
                        ).await;
                    }
                    native_endpoint_retired = true;
                    break;
                }
                result = wait_task_events(task_events.flatten()) => {
                    if let Some(mut session) = plugin.task_session.take() {
                        let _ = session.native.terminate(true, Instant::now() + RPC_TIMEOUT).await;
                    }
                    native_retirement = result;
                    native_endpoint_retired = true;
                    break;
                }
                request = requests.recv() => request,
                () = eliot_plugin::retry::wait_until(initial_start_deadline), if detached && original_start.is_none() => {
                    break;
                }
                _ = live_ticks.tick(), if plugin.observer.as_ref().is_some_and(ObserverSession::live_poll_enabled) => {
                    let initialized = plugin
                        .initialized
                        .as_ref()
                        .ok_or_else(|| not_initialized("Codex"))?;
                    let observer = plugin
                        .observer
                        .as_mut()
                        .ok_or_else(|| not_initialized("Codex"))?;
                    let until = Instant::now() + LIVE_POLL_DEADLINE;
                    // Each operation uses this deadline. Finish any publication
                    // before dispatching another command on the same observer.
                    let attached = daemon_peer.borrow().clone();
                    if let Some(client) = attached {
                        let _ = observer.poll_live(&client, &initialized.credential, until).await;
                    }
                    continue;
                }
            }
        };
        let Some((request, client)) = request else {
            break;
        };
        if !detached && daemon_peer.borrow().is_none() {
            break;
        }
        if client.is_retired() {
            if detached {
                continue;
            }
            break;
        }
        let is_shutdown = request.method == "shutdown";
        let result = if request.method == "runtime.start_readback" {
            plugin.runtime_start_readback(binding.as_ref(), &request.params)
        } else if request.method == "agent.snapshot" {
            match eliot_plugin::preemptible_snapshot(
                &mut requests,
                plugin.dispatch(&request, &client),
            )
            .await
            {
                eliot_plugin::SnapshotDispatch::Ready(result) => result,
                eliot_plugin::SnapshotDispatch::Preempted(next) => {
                    let preempted = client
                        .respond(
                            request.id.clone(),
                            Err(Error::new(
                                ErrorCode::Busy,
                                "status snapshot was preempted by a host request",
                            )),
                            Instant::now() + RPC_TIMEOUT,
                        )
                        .await;
                    if preempted.is_err() && !detached {
                        break;
                    }
                    let Some(next) = next else { break };
                    pending_request = Some(next);
                    continue;
                }
            }
        } else {
            match plugin.retained_start(binding.as_ref(), &request, &mut original_start) {
                Ok(Some(result)) => Ok(result),
                Ok(None) => plugin.dispatch(&request, &client).await,
                Err(error) => Err(error),
            }
        };
        let task_shutdown_error = if is_shutdown && had_task_session {
            result.as_ref().err().cloned()
        } else {
            None
        };
        let response = client
            .respond(request.id, result, Instant::now() + RPC_TIMEOUT)
            .await;
        if is_shutdown {
            if had_task_session {
                native_retirement = task_shutdown_error.map_or(response, Err);
                native_endpoint_retired = true;
            } else {
                completed_shutdown = response.is_ok();
            }
            break;
        }
        if response.is_err() && !detached {
            break;
        }
    }

    if !completed_shutdown && !native_endpoint_retired {
        if let Some(attachment) = stdio_attachment {
            attachment.send_replace(None);
        }
        if let Some(mut session) = plugin.task_session.take() {
            native_retirement = tokio::select! {
                result = wait_task_events(session.event_actor.as_mut()) => {
                    let stopped = session.native.terminate(true, Instant::now() + RPC_TIMEOUT).await;
                    result.and(stopped.map(|_| ()))
                }
                () = eliot_plugin::native_lifecycle::wait_for_native_exit(Some(&mut session.native.transport)) => {
                    if let Some(actor) = session.event_actor.as_mut() {
                        eliot_plugin::native_lifecycle::drain_native_exit(
                            &mut session.native.transport,
                            wait_task_events(Some(actor)),
                        ).await
                    } else {
                        Ok(())
                    }
                }
            };
            native_endpoint_retired = true;
        } else if let Some(session) = plugin.session.as_mut()
            && session.deadlines.is_some()
        {
            native_retirement = tokio::select! {
                () = eliot_plugin::native_lifecycle::wait_for_native_exit(Some(&mut session.native.transport)) => {
                    drain_agent_runtime(session).await
                }
                result = wait_agent_deadlines(session.deadlines.as_mut()) => {
                    let stopped = retire_agent_runtime(session).await;
                    result.and(stopped)
                }
            };
            native_endpoint_retired = true;
        } else {
            plugin.shutdown_owned().await;
        }
    }
    if native_endpoint_retired {
        native_retirement
    } else if completed_shutdown {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::TransportClosed,
            "Codex plugin input closed before shutdown completed",
        ))
    }
}

fn validate_runtime_start(
    binding: Option<&eliot_plugin::peer::journal::Binding>,
    request: &RpcRequest,
) -> Result<()> {
    use eliot_plugin::peer::journal::Binding;
    let Some(binding) = binding else {
        return Ok(());
    };
    let offered = match request.method.as_str() {
        "agent.start" => {
            let params: AgentStartParams = decode(&request.params, "invalid Runtime Agent start")?;
            Binding {
                scope: eliot_core::ExecutionScope::AgentGeneration {
                    agent_id: params.agent_id,
                    generation: params.generation,
                },
                start_op_id: params.command_id,
                start_rev: None,
            }
        }
        "task.start" => {
            let params: TaskAttemptStartParams =
                decode(&request.params, "invalid Runtime Task start")?;
            Binding::from(&params.scope)
        }
        _ => return Ok(()),
    };
    if &offered != binding {
        return Err(Error::new(
            ErrorCode::ScopeMismatch,
            "start is not bound to this Runtime",
        ));
    }
    Ok(())
}

impl CodexPlugin {
    fn retained_start(
        &self,
        binding: Option<&eliot_plugin::peer::journal::Binding>,
        request: &RpcRequest,
        original_start: &mut Option<[u8; 32]>,
    ) -> Result<Option<Value>> {
        let Some(binding) = binding else {
            return Ok(None);
        };
        if !matches!(request.method.as_str(), "agent.start" | "task.start") {
            return Ok(None);
        }
        validate_runtime_start(Some(binding), request)?;
        let digest = eliot_plugin::peer::journal::digest(&request.params)?;
        if let Some(original) = original_start {
            if *original != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Runtime start ID was reused with different input",
                ));
            }
            let params = serde_json::to_value(binding)
                .map_err(|_| Error::new(ErrorCode::Internal, "encode Runtime start binding"))?;
            let result = self.runtime_start_readback(Some(binding), &params)?;
            if result.is_null() {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Original Runtime start outcome is unresolved",
                ));
            }
            return Ok(Some(result));
        }
        *original_start = Some(digest);
        Ok(None)
    }

    fn runtime_start_readback(
        &self,
        binding: Option<&eliot_plugin::peer::journal::Binding>,
        params: &Value,
    ) -> Result<Value> {
        let offered: eliot_plugin::peer::journal::Binding =
            decode(params, "invalid Runtime start readback")?;
        if binding != Some(&offered) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "readback is not bound to this Runtime start",
            ));
        }
        let Some(initialized) = &self.initialized else {
            return Ok(Value::Null);
        };
        let instance_dir = &initialized.instance_dir;
        let manifest = codex_manifest().with_protocol(initialized.protocol);
        if let Some(session) = self.session.as_ref().filter(|session| {
            session.start_command_id == offered.start_op_id && session.phase == SessionPhase::Ready
        }) && let Some(thread) = &session.thread_id
        {
            return Ok(
                json!({"native_scope":session.native_scope, "native_ref":thread, "instance_dir":instance_dir, "manifest":manifest}),
            );
        }
        if let Some(session) = &self.task_session
            && eliot_plugin::peer::journal::Binding::from(&session.start_scope) == offered
        {
            return Ok(
                json!({"native_scope":session.native_scope, "native_ref":session.native_ref, "instance_dir":instance_dir, "manifest":manifest}),
            );
        }
        Ok(Value::Null)
    }

    async fn dispatch(&mut self, request: &RpcRequest, client: &PeerClient) -> Result<Value> {
        if self
            .initialized
            .as_ref()
            .is_some_and(|initialized| initialized.discovery_only)
            && !matches!(
                request.method.as_str(),
                "discover" | "discover.initialize" | "shutdown"
            )
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "credentialless Codex reader only supports discovery and shutdown",
            ));
        }
        let result = match request.method.as_str() {
            "initialize" => self.initialize(&request.params),
            "discover.initialize" => self.initialize_discovery(&request.params),
            "discover" => self.discover(&request.params).await,
            "profile.store" => self.profile_store(&request.params).await,
            "model.list" => self.model_list(&request.params).await,
            "quota.read" => self.quota_read(&request.params).await,
            "native.archive" => self.native_archive(&request.params).await,
            "native.unarchive" => self.native_unarchive(&request.params).await,
            "native.turn_evidence" => crate::history::read(&request.params).await,
            "task.turn_evidence" => self.task_turn_evidence(&request.params).await,
            "task.hooks.qualify" => self.task_hooks_qualify(&request.params).await,
            "agent.attach" => self.attach(&request.params).await,
            "agent.detach" => self.detach(&request.params).await,
            "agent.validate_start" => self.validate_start(&request.params),
            "agent.start" => Box::pin(self.start(&request.params, client)).await,
            "task.start" => Box::pin(self.task_start(&request.params, client)).await,
            "task.start_readback" => self.task_start_readback(&request.params),
            "task.revision_ready" => self.task_revision_ready(&request.params).await,
            "task.revision_changed" => self.task_revision_changed(&request.params, client).await,
            "task.revision_readback" => self.task_revision_readback(&request.params),
            "task.initial_send" => self.task_initial_send(&request.params, client).await,
            "task.check_effort" => self.task_check_effort(&request.params).await,
            "task.initial_readback" => self.task_detector_readback(&request.params).await,
            "task.turn_control" => self.task_turn_control(&request.params).await,
            "agent.start.continue" => Box::pin(self.continue_start(&request.params)).await,
            "agent.command" => self.command(&request.params, client).await,
            "agent.snapshot" => self.snapshot(&request.params).await,
            "agent.stop" => self.stop(&request.params).await,
            "shutdown" => self.shutdown(&request.params).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Codex plugin method is not implemented",
            )),
        };
        let Some(session) = self.session.as_ref() else {
            return result;
        };
        attach_reply_diagnostics(
            result,
            &request.method,
            "Codex",
            |error| session.native_client.diagnostic_error(error),
            |_| Error::new(ErrorCode::Unknown, ""),
        )
    }

    async fn task_turn_evidence(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some()
                || self.task_session.is_some()
                || self.failed_start.is_some()
                || self.failed_attach.is_some()
                || self.observer.is_some(),
            "Codex",
            "task.turn_evidence",
        )?;
        let request: NativeTurnEvidenceRequest =
            decode(raw, "Codex task.turn_evidence params are invalid")?;
        let (launch, secrets, metadata_secrets) =
            self.reader_launch(&request.profile, &request.target_environment)?;
        crate::history::task_read(request, launch, metadata_secrets, secrets).await
    }

    async fn task_hooks_qualify(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some()
                || self.task_session.is_some()
                || self.failed_start.is_some()
                || self.failed_attach.is_some()
                || self.observer.is_some(),
            "Codex",
            "task.hooks.qualify",
        )?;
        let request: TaskHookQualificationRequest =
            decode(raw, "Codex task.hooks.qualify params are invalid")?;
        let (launch, secrets, metadata_secrets) =
            self.reader_launch(&request.profile, &request.target_environment)?;
        let cwd = launch.cwd.to_string_lossy().into_owned();
        let deadline = Instant::now() + crate::discovery::READ_TIMEOUT;
        let (mut native, drainer, _) =
            crate::discovery::start_initialized_reader_with_experimental_api(
                launch,
                &metadata_secrets,
                &secrets,
                deadline,
                true,
            )
            .await?;
        let client = native.client();
        let readback = async {
            let route = CodexRoute::from_profile(&request.profile)?;
            let fields: ProfileFields =
                serde_json::from_value(request.profile.clone()).map_err(|error| {
                    Error::new(
                        ErrorCode::ProfileError,
                        format!("Codex hook qualification profile is invalid: {error}"),
                    )
                })?;
            let mut params = json!({
                "cwd": cwd,
                "modelProvider": route.provider(),
                "sandbox": "read-only",
                "approvalPolicy": "never",
                "ephemeral": true,
                "config": {}
            });
            if let Some(model) = fields.model.filter(|model| !model.trim().is_empty()) {
                params["model"] = json!(model);
            }
            let config = HookConfig::candidate();
            config.configure(&mut params);
            let response = client
                .call("thread/start", params, deadline)
                .await
                .map_err(|error| client.diagnostic_error(error))?;
            let thread_id = response
                .pointer("/thread/id")
                .and_then(Value::as_str)
                .filter(|thread_id| !thread_id.trim().is_empty())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex Task hook qualification omitted its native thread identity",
                    )
                })?;
            let hooks = TaskHooks::read(&client, thread_id, &config).await;
            Ok::<_, Error>(json!({
                "configuration_digest": hooks.configuration_digest()
            }))
        }
        .await;
        let cleanup = crate::discovery::finish_reader(&mut native, Some(drainer)).await;
        cleanup?;
        readback
    }

    fn initialize(&mut self, raw: &Value) -> Result<Value> {
        let params: InitializeParams = decode(raw, "Codex plugin initialize params are invalid")?;
        if !initialize_fields_valid(&params) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex plugin initialize requires a private instance directory, and credential",
            ));
        }
        self.initialize_instance(params, false)
    }

    fn initialize_discovery(&mut self, raw: &Value) -> Result<Value> {
        let params: InitializeParams =
            decode(raw, "Codex discovery initialize params are invalid")?;
        if !params.credential.is_empty() || params.instance_dir.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex discovery initialize requires a private instance directory and no credential",
            ));
        }
        if self.session.is_some()
            || self.task_session.is_some()
            || self.observer.is_some()
            || self.failed_start.is_some()
            || self.failed_attach.is_some()
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex discovery initialize is unavailable after session setup",
            ));
        }
        self.initialize_instance(params, true)
    }

    fn initialize_instance(
        &mut self,
        params: InitializeParams,
        discovery_only: bool,
    ) -> Result<Value> {
        let protocol = params.select_protocol()?;
        let journal_root = params.store_root.map(PathBuf::from);
        if let Some(existing) = &self.initialized {
            if existing.protocol != protocol
                || existing.credential != params.credential
                || existing.instance_dir != params.instance_dir
                || existing.journal_root != journal_root
                || existing.discovery_only != discovery_only
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Codex plugin is already initialized for another instance",
                ));
            }
        } else {
            self.initialized = Some(Initialized {
                protocol,
                credential: params.credential,
                instance_dir: params.instance_dir,
                journal_root,
                discovery_only,
            });
        }
        serde_json::to_value(codex_manifest().with_protocol(protocol)).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex plugin manifest could not be encoded",
            )
        })
    }

    async fn discover(&self, raw: &Value) -> Result<Value> {
        if !self.initialized.as_ref().is_some_and(|initialized| {
            initialized.discovery_only && initialized.credential.is_empty()
        }) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Codex discovery requires the credentialless read-only bootstrap",
            ));
        }
        ensure_dedicated_reader(
            self.session.is_some()
                || self.failed_start.is_some()
                || self.failed_attach.is_some()
                || self.observer.is_some(),
            "Codex",
            "discovery",
        )?;
        let params: DiscoverParams = decode(raw, "Codex discover params are invalid")?;
        let (launch, secrets, metadata_secrets) =
            self.reader_launch(&params.profile, &params.target_environment)?;
        crate::discovery::discover(params, launch, secrets, metadata_secrets).await
    }

    /// Read-only native model catalogue for `harness.models`. A dedicated
    /// reader plugin instance pages `model/list` with no thread, no input
    /// and no inference; the default entry is the native `isDefault`.
    async fn model_list(&self, raw: &Value) -> Result<Value> {
        let occupied =
            self.session.is_some() || self.failed_start.is_some() || self.observer.is_some();
        let snapshot =
            eliot_plugin::session::model_catalogue_profile(raw, occupied, "codex", "Codex", false)?;
        let route = CodexRoute::from_profile(snapshot)?;
        let program = if raw["qualify_cyber_access_program"] == true {
            profile_cyber_access_program(snapshot.get("cyber_access_program"))?
        } else {
            None
        };
        let empty_environment = json!({});
        let environment = raw
            .get("target_environment")
            .filter(|_| program.is_some())
            .unwrap_or(&empty_environment);
        let (launch, secrets, metadata_secrets) = self.reader_launch(snapshot, environment)?;
        let entries = crate::discovery::list_models(
            launch,
            &route,
            &metadata_secrets,
            &secrets,
            program.is_some(),
            tokio::time::Instant::now() + crate::discovery::READ_TIMEOUT,
        )
        .await?;
        if let Some(program) = program {
            require_cyber_access_program(&entries, snapshot["model"].as_str(), program)?;
        }
        let default = entries
            .iter()
            .find(|entry| entry.is_default)
            .map(|entry| entry.id.clone());
        let models: Vec<Value> = entries
            .into_iter()
            .map(|entry| {
                json!({
                    "id": entry.id,
                    "display_name": eliot_core::api::harness::native_model_display_name(&entry.display_name),
                    "default": entry.is_default,
                    "efforts": entry.supported_reasoning_efforts.into_iter().map(|effort| effort.reasoning_effort).collect::<Vec<_>>(),
                    "default_effort": entry.default_reasoning_effort,
                })
            })
            .collect();
        Ok(json!({"models": models, "default": default}))
    }

    /// Read-only native account quota for `harness.quota`. A dedicated
    /// reader plugin instance calls `account/rateLimits/read` (plus
    /// `account/usage/read` when useful) with no thread, no input and no
    /// inference. Only quota signals are projected into `details`; account
    /// identity (including any email) is never read or returned.
    async fn quota_read(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some() || self.observer.is_some(),
            "Codex",
            "quota.read",
        )?;
        let params = eliot_plugin::quota::decode(raw)?;
        let snapshot = &params.profile;
        ensure_reader_harness(snapshot, "codex", "Codex", "quota.read")?;
        let (launch, secrets, metadata_secrets) =
            self.reader_launch(snapshot, &params.environment)?;
        let details = crate::discovery::read_quota(
            launch,
            &metadata_secrets,
            &secrets,
            tokio::time::Instant::now() + crate::discovery::READ_TIMEOUT,
        )
        .await?;
        Ok(json!({"details": details}))
    }

    /// Archive one thread through the documented `thread/archive` method. A
    /// dedicated reader plugin instance performs the call with no turn and
    /// no inference; raw session files are never touched. Used by Swarm
    /// cleanup for terminal Swarm-created Codex Agents; harnesses without a
    /// documented archive surface report no native archive and keep their
    /// sessions.
    async fn native_archive(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some() || self.observer.is_some(),
            "Codex",
            "native.archive",
        )?;
        let params: NativeArchiveParams = decode(raw, "Codex native.archive params are invalid")?;
        let profile = &params.profile;
        ensure_reader_harness(profile, "codex", "Codex", "native.archive")?;
        let environment = params.target_environment.unwrap_or_else(|| json!({}));
        let (launch, secrets, metadata_secrets) = self.reader_launch(profile, &environment)?;
        let binding = frozen_store_binding(profile.as_object().ok_or_else(|| {
            Error::new(ErrorCode::ProfileError, "archive requires a frozen profile")
        })?)?;
        crate::discovery::archive_thread(
            launch,
            &binding,
            params.native_ref,
            &metadata_secrets,
            &secrets,
            tokio::time::Instant::now() + crate::discovery::READ_TIMEOUT,
        )
        .await?;
        Ok(json!({"archived": true}))
    }

    fn reader_launch(
        &self,
        profile: &Value,
        environment: &Value,
    ) -> Result<(NativeLaunch, Vec<String>, Vec<String>)> {
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        let route = CodexRoute::from_profile(profile)?;
        let profile = profile.as_object().ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Codex discovery requires a frozen profile object",
            )
        })?;
        if profile.get("harness").and_then(Value::as_str) != Some("codex") {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex discovery received another harness",
            ));
        }
        let program = match profile.get("cmd") {
            Some(Value::String(program)) if !program.trim().is_empty() => OsString::from(program),
            None => OsString::from("codex"),
            _ => {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Codex discovery cmd must name one executable",
                ));
            }
        };
        let TargetEnvironment {
            mut variables,
            mut secrets,
            mut metadata_secrets,
        } = target_environment(Some(environment), profile.get("pass_env"))?;
        route.capture_client_secret(&variables, &mut secrets, &mut metadata_secrets, false)?;
        route.strip_client_key(&mut variables);
        if variables.iter().any(|(name, _)| {
            name.to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("ELIOT_AGENT_")
        }) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "discovery cannot receive Agent identity or tokens",
            ));
        }
        if !initialized.credential.is_empty() {
            secrets.push(initialized.credential.clone());
            metadata_secrets.push(initialized.credential.clone());
        }
        let native_subagents = profile.get("native_subagents").and_then(Value::as_str);
        let launch = NativeLaunch {
            program,
            args: route.args_with_native_subagents(native_subagents)?,
            cwd: PathBuf::from(&initialized.instance_dir),
            environment: variables,
        };
        let launch = if profile.get("stand_native_store") == Some(&Value::Bool(true)) {
            let root = environment["CODEX_SQLITE_HOME"]
                .as_str()
                .map(Path::new)
                .filter(|root| root.is_absolute())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProfileError,
                        "stand Codex SQLite root is missing",
                    )
                })?;
            crate::discovery::pinned_launch(&launch, root)?
        } else {
            launch
        };
        Ok((launch, secrets, metadata_secrets))
    }

    async fn profile_store(&mut self, raw: &Value) -> Result<Value> {
        if self.session.is_some()
            || self.failed_start.is_some()
            || self.failed_attach.is_some()
            || self.observer.is_some()
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex profile.store requires a dedicated metadata instance",
            ));
        }
        if !raw.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex profile.store params are invalid",
            ));
        }
        let params: ProfileStoreParams = decode(raw, "Codex profile.store params are invalid")?;
        let workspace = Path::new(&params.workspace);
        if params.workspace.trim().is_empty() || !workspace.is_dir() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex profile.store requires an existing workspace",
            ));
        }
        let (mut launch, diagnostic_secrets, metadata_secrets) =
            self.reader_launch(&params.profile, &params.target_environment)?;
        launch.cwd = workspace.to_path_buf();
        let profile_object = params.profile.as_object().ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Codex profile.store requires a frozen profile object",
            )
        })?;
        let (mcp_policy, mcp_allow) = policy_from_profile(profile_object)?;
        let mcp_cloud_hostname = cloud_hostname_from_profile(profile_object);
        let controller_executable = std::env::current_exe().ok();
        let controller_executable = controller_executable
            .as_ref()
            .and_then(|path| path.to_str());
        let binding = crate::discovery::profile_store(
            &launch,
            &params.target_environment,
            &metadata_secrets,
            &diagnostic_secrets,
            mcp_policy == McpPolicy::Minimal,
            &mcp_allow,
            controller_executable,
            mcp_cloud_hostname.as_deref(),
            Instant::now() + crate::discovery::READ_TIMEOUT,
        )
        .await?;
        serde_json::to_value(binding).map_err(|_| {
            Error::new(
                ErrorCode::NativeScopeUnverified,
                "Codex native store binding could not be encoded",
            )
        })
    }

    async fn attach(&mut self, raw: &Value) -> Result<Value> {
        let params: ObserverAttachParams = decode(raw, "Codex observer attach params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        if self.session.is_some() || self.failed_start.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex observation requires a dedicated plugin instance",
            ));
        }
        // The daemon calls agent.attach once per freshly spawned reader.
        if self.observer.is_some() || self.failed_attach.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex plugin already received agent.attach",
            ));
        }
        observe::validate_attach_binding(&params)?;
        let (launch, secrets, metadata_secrets) =
            match self.reader_launch(&params.profile, &params.target_environment) {
                Ok(launch) => launch,
                Err(_) => {
                    self.failed_attach = Some(FailedAttach);
                    return Ok(observe::failed_attach_result(
                        &params,
                        "observer_preparation_failed",
                    ));
                }
            };
        if let Err(error) = observe::validate_attach_preparation(&params, &secrets) {
            if error.code == ErrorCode::FrameTooLarge {
                self.failed_attach = Some(FailedAttach);
                return Ok(observe::failed_attach_result(
                    &params,
                    "observer_preparation_failed",
                ));
            }
            return Err(error);
        }
        let failure = observe::failed_attach_result(&params, "native_start_failed");
        // A scope refusal proves no native effect: only the read-only store
        // probe ran.
        let scope_failure = observe::failed_attach_result(&params, "observer_preparation_failed");
        let attach = ObserverSession::attach(
            params,
            launch,
            secrets,
            metadata_secrets,
            Instant::now() + crate::discovery::READ_TIMEOUT,
        )
        .await;
        match attach {
            Ok((observer, result)) => {
                self.observer = Some(observer);
                Ok(result)
            }
            Err(error) if is_proven_observer_start_failure(&error) => {
                self.failed_attach = Some(FailedAttach);
                Ok(failure)
            }
            Err(error) if is_proven_scope_refusal(&error) => {
                self.failed_attach = Some(FailedAttach);
                Ok(scope_failure)
            }
            Err(error) => Err(error),
        }
    }

    async fn detach(&mut self, raw: &Value) -> Result<Value> {
        let params: ObserverDetachParams = decode(raw, "Codex observer detach params are invalid")?;
        self.observer
            .as_mut()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unsupported,
                    "Codex plugin has no observation attachment",
                )
            })?
            .detach(&params, Instant::now() + crate::discovery::READ_TIMEOUT)
            .await
    }

    fn validate_start(&self, raw: &Value) -> Result<Value> {
        let params: AgentStartParams = decode(raw, "Codex agent.start params are invalid")?;
        params.validate()?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        validate_start_plan(&params, initialized)?;
        Ok(json!({"validated": true}))
    }

    /// Open the native Codex thread for a TaskAttempt without entering the
    /// Agent start/event path. The exact session binding is returned before
    /// the daemon is allowed to call `task.initial_send`.
    async fn task_start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        if self.task_session.is_some() || self.session.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex plugin already owns a controlled native session",
            ));
        }
        let params: TaskAttemptStartParams =
            decode(raw, "Codex TaskAttempt start params are invalid")?;
        let start_scope = params.scope.clone();
        let session = Self::open_task_session(
            self.initialized.as_ref(),
            self.daemon_peer.as_ref(),
            params,
            &start_scope,
            None,
            None,
            peer,
        )
        .await?;
        let result =
            json!({"native_scope": session.native_scope, "native_ref": session.native_ref});
        self.task_session = Some(session);
        Ok(result)
    }

    async fn open_task_session(
        initialized: Option<&Initialized>,
        daemon_peer: Option<&watch::Receiver<Option<PeerClient>>>,
        params: TaskAttemptStartParams,
        start_scope: &CommandScope,
        retained_turn: Option<&str>,
        previous: Option<&mut TaskSession>,
        peer: &PeerClient,
    ) -> Result<TaskSession> {
        params.validate()?;
        let initialized = initialized.ok_or_else(|| not_initialized("Codex"))?;
        let journal_root = Path::new(&initialized.instance_dir)
            .parent()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "Task fact source has no owned journal root",
                )
            })?;
        let binding = eliot_plugin::peer::journal::Binding::from(start_scope);
        let journal =
            eliot_plugin::peer::journal::Journal::open(binding.path(journal_root)?, binding, false)
                .await?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task source has no journal for its committed start",
                    )
                })?;
        let profile = params.profile.as_object().ok_or_else(|| {
            local_start_plan_profile_error("TaskAttempt requires a frozen Codex profile")
        })?;
        let cyber_access_program =
            profile_cyber_access_program(profile.get("cyber_access_program"))?;
        if profile.get("harness").and_then(Value::as_str) != Some("codex") {
            return Err(local_start_plan_profile_error(
                "Codex TaskAttempt received a profile for another harness",
            ));
        }
        let route = CodexRoute::from_profile(&params.profile)?;
        let frozen_store = frozen_store_binding(profile)?;
        let fields: ProfileFields =
            serde_json::from_value(params.profile.clone()).map_err(|error| {
                local_start_plan_profile_error(format!("Codex frozen profile is invalid: {error}"))
            })?;
        let requested_model = fields.model.filter(|value| !value.trim().is_empty());
        let daemon_model = fields.daemon_model.filter(|value| !value.trim().is_empty());
        if requested_model
            .as_ref()
            .zip(daemon_model.as_ref())
            .is_some_and(|(requested, frozen)| requested != frozen)
        {
            return Err(local_start_plan_profile_error(
                "Codex frozen daemon model does not match the requested model",
            ));
        }
        let requested_effort = fields.effort.filter(|value| !value.trim().is_empty());
        let sandbox_mode = match fields.permissions {
            SandboxPermissions::ReadOnly => NativeSandboxMode::ReadOnly,
            SandboxPermissions::WorkspaceWrite => NativeSandboxMode::WorkspaceWrite,
            SandboxPermissions::DangerFullAccess => NativeSandboxMode::DangerFullAccess,
        };
        let approval_policy = fields.approval_policy.as_str().to_owned();
        let workspace = PathBuf::from(&params.workspace);
        if !workspace.is_dir() {
            return Err(local_start_plan_profile_error(
                "Codex TaskAttempt workspace must be an existing directory",
            ));
        }
        let program = profile
            .get("cmd")
            .map(|value| {
                value
                    .as_str()
                    .filter(|value| !value.trim().is_empty())
                    .map(OsString::from)
                    .ok_or_else(|| {
                        local_start_plan_profile_error(
                            "Codex profile cmd must be one executable path",
                        )
                    })
            })
            .transpose()?
            .unwrap_or_else(|| OsString::from("codex"));
        let mut target =
            target_environment(Some(&params.target_environment), profile.get("pass_env"))?;
        target.variables.retain(|(key, _)| {
            let key = key.to_string_lossy().to_ascii_uppercase();
            !["ELIOT_AGENT_", "ELIOT_OWNER_", "ELIOT_RUN_"]
                .iter()
                .any(|prefix| key.starts_with(prefix))
        });
        for (name, value) in [
            ("ELIOT_TASK_ID", params.scope.task.as_str()),
            ("ELIOT_TASK_OP_ID", params.scope.op_id.as_str()),
            ("ELIOT_TASK_ATTEMPT_ID", params.scope.attempt_id.as_str()),
        ] {
            target
                .variables
                .push((OsString::from(name), OsString::from(value)));
        }
        let mut secrets = target.secrets;
        let mut metadata_secrets = target.metadata_secrets;
        route.capture_client_secret(
            &target.variables,
            &mut secrets,
            &mut metadata_secrets,
            true,
        )?;
        secrets.push(initialized.credential.clone());
        secrets.push(params.task_credential.clone());
        metadata_secrets.push(initialized.credential.clone());
        metadata_secrets.push(params.task_credential.clone());
        if !params.task_stop_secret.is_empty() {
            secrets.push(params.task_stop_secret.clone());
            metadata_secrets.push(params.task_stop_secret.clone());
        }
        let base_args = route.args_with_native_subagents(fields.native_subagents.as_deref())?;
        let launch = NativeLaunch {
            program: program.clone(),
            args: base_args.clone(),
            cwd: workspace.clone(),
            environment: target.variables.clone(),
        };
        let (mcp_policy, mcp_allow) = policy_from_profile(profile)?;
        let cloud_hostname = cloud_hostname_from_profile(profile);
        let executable = std::env::current_exe().map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("resolve Eliot executable for Task MCP exclusion: {error}"),
            )
        })?;
        let executable_text = executable.to_str();
        let project_doc_max_bytes = crate::instructions::project_doc_override(profile);
        let probe_surface = crate::discovery::read_effective_mcp_surface(
            &launch,
            &frozen_store,
            &metadata_secrets,
            &secrets,
            Instant::now() + RPC_TIMEOUT,
        )
        .await?;
        let (mut mcp_disables, plugin_disables) = if mcp_policy == McpPolicy::Minimal {
            (
                compute_disables(
                    &probe_surface.servers,
                    &mcp_allow,
                    "",
                    &metadata_secrets,
                    executable_text,
                    cloud_hostname.as_deref(),
                )?,
                compute_plugin_disables(&probe_surface.plugins, &mcp_allow)?,
            )
        } else {
            (
                compute_owner_disables(
                    &probe_surface.servers,
                    "",
                    executable_text,
                    cloud_hostname.as_deref(),
                    &metadata_secrets,
                )?,
                Vec::new(),
            )
        };
        for synthetic in synthetic_swarm_owner_disables() {
            if !mcp_disables
                .iter()
                .any(|existing| existing.name == synthetic.name)
            {
                mcp_disables.push(synthetic);
            }
        }
        if mcp_policy == McpPolicy::Minimal
            && let Some(apps) = synthetic_apps_disable(&mcp_allow)
            && !mcp_disables
                .iter()
                .any(|existing| existing.name == apps.name)
        {
            mcp_disables.push(apps);
        }
        let mut args = task_args_with_mcp_disables(
            base_args,
            &mcp_disables,
            &plugin_disables,
            project_doc_max_bytes,
        )?;
        let server = format!(
            "eliot_task_{}",
            params.scope.attempt_id.to_ascii_lowercase()
        );
        if !crate::mcp::is_addressable_override_name(&server) {
            return Err(local_start_plan_profile_error(
                "Task Attempt MCP identity is invalid",
            ));
        }
        let mut overrides = Vec::new();
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{server}.command"),
            toml_string(executable_text.ok_or_else(|| {
                local_start_plan_profile_error("Task Attempt MCP executable path is not UTF-8")
            })?)?,
        );
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{server}.args"),
            "[\"mcp\", \"--require-attempt\"]".to_owned(),
        );
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{server}.env_vars"),
            "[\"ELIOT_TASK_CREDENTIAL\", \"ELIOT_TASK_DATA_SCOPE\", \"ELIOT_HOME\"]".to_owned(),
        );
        // Codex can require approval for write tools even when the server is
        // connected. This tool's daemon authority is limited to the Attempt.
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{server}.tools.swarm_run.approval_mode"),
            "\"approve\"".to_owned(),
        );
        // Legacy notify inherits the app-server environment outside the tool
        // policy. A Task process must not run it with the Stop hook secret.
        push_task_override(&mut overrides, "notify", "[]".to_owned());
        // Hook processes inherit the app-server environment unfiltered, while
        // agent tools get the shell policy's environment. Setting this one
        // key masks the Stop hook secret from every agent tool and keeps the
        // user's own exclude, set and include_only entries. The MCP server's
        // env_vars allowlist above never names it.
        // [hook env](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/hooks/src/registry.rs#L84-L86),
        // [tool env](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/protocol/src/shell_environment.rs#L157-L162)
        push_task_override(
            &mut overrides,
            "shell_environment_policy.set.ELIOT_TASK_STOP_SECRET",
            "\"\"".to_owned(),
        );
        let app_server = args
            .iter()
            .position(|arg| arg == OsStr::new("app-server"))
            .ok_or_else(|| {
                local_start_plan_profile_error("Codex app-server route is unavailable")
            })?;
        args.splice(app_server..app_server, overrides);
        let hook_config = HookConfig::for_route(params.task_hook_surface, params.task_hook_config);
        // An unqualified or observation-only thread must not be able to use
        // a callback even if a resumed or user-supplied hook invokes it.
        let stop_secret = if hook_config.as_ref().is_some_and(HookConfig::can_block) {
            params.task_stop_secret.as_str()
        } else {
            ""
        };
        for (name, value) in [
            ("ELIOT_TASK_CREDENTIAL", params.task_credential.as_str()),
            ("ELIOT_TASK_STOP_SECRET", stop_secret),
            ("ELIOT_TASK_DATA_SCOPE", params.task_data_scope.as_str()),
            ("ELIOT_HOME", params.task_data_root.as_str()),
        ] {
            target
                .variables
                .retain(|(key, _)| !key.to_string_lossy().eq_ignore_ascii_case(name));
            target
                .variables
                .push((OsString::from(name), OsString::from(value)));
        }
        let launch = NativeLaunch {
            program,
            args,
            cwd: workspace.clone(),
            environment: target.variables,
        };
        let launch = command_launch(crate::discovery::pinned_launch_for_binding(
            &launch,
            &frozen_store,
        )?)?;
        let mut native =
            NativeProcess::spawn(launch, SecretPolicy::new(secrets.iter().cloned())).await?;
        let frames = native.take_frames()?;
        let client = native.client();
        let (selected, native_scope, codex_home) = Self::initialize_native(
            &client,
            &workspace,
            requested_model.as_deref(),
            daemon_model.as_deref(),
            requested_effort.as_deref(),
            hook_config.is_some(),
            NativeStartContext {
                route: &route,
                store: &frozen_store,
                catalogue_digest: profile
                    .get("native_launch_metadata")
                    .and_then(|metadata| metadata.get("catalogue_digest"))
                    .and_then(Value::as_str),
                metadata_secrets: &metadata_secrets,
                resuming: params.native_session.is_some(),
                cyber_access_program,
            },
        )
        .await?;
        let principal = if let Some(previous) = previous {
            let principal =
                prove_replacement_principal(&mut native, &route, previous.principal.as_ref())
                    .await?;
            previous.require_deadline_turn_authority()?;
            let until = Instant::now() + RPC_TIMEOUT;
            previous.terminate_native(false, until).await?;
            let drained = timeout_at(until, wait_task_events(previous.event_actor.as_mut()))
                .await
                .map_err(|_| Error::new(ErrorCode::Unknown, "Task fact source did not drain"))?;
            previous.event_actor = None;
            drained?;
            Some(principal)
        } else {
            prove_current_principal(&client, &route)
                .await
                .ok()
                .flatten()
        };
        let developer_instructions = format!(
            "Use this Attempt's MCP server `{server}`. In Code Mode the tool is `mcp__{server}__swarm_run`.\n\n{TASK_REPORTING_INSTRUCTIONS}"
        );
        let thread_method;
        let mut thread_params = if let Some(session) = &params.native_session {
            session.validate()?;
            if session.native_scope != native_scope {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "TaskAttempt resume session is outside the authenticated Codex scope",
                ));
            }
            if let Some(turn) = retained_turn {
                verify_resume_preflight(&client, &session.native_ref, Some(turn), false).await?;
            } else {
                let thread = read_owned_thread(&client, &session.native_ref).await?;
                if !matches!(
                    thread.pointer("/status/type").and_then(Value::as_str),
                    Some("idle" | "notLoaded")
                ) {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Codex retained Task thread is active or has no resumable runtime status",
                    ));
                }
            }
            thread_method = "thread/resume";
            serde_json::to_value(NativeThreadResumeParams {
                thread_id: session.native_ref.clone(),
                exclude_turns: true,
                model: Some(selected.id.clone()),
                model_provider: Some(route.provider().to_owned()),
                cwd: Some(workspace.to_string_lossy().into_owned()),
                sandbox: Some(sandbox_mode),
                approval_policy: Some(json!(approval_policy)),
                developer_instructions: Some(developer_instructions),
                config: NativeThreadConfigOverrides::from_profile(
                    selected.effort.clone(),
                    fields.native_subagents.as_deref(),
                    true,
                    &[],
                ),
            })
        } else {
            thread_method = "thread/start";
            serde_json::to_value(NativeThreadStartParams {
                cwd: Some(workspace.to_string_lossy().into_owned()),
                model: Some(selected.id.clone()),
                model_provider: Some(route.provider().to_owned()),
                sandbox: Some(sandbox_mode),
                approval_policy: Some(json!(approval_policy)),
                developer_instructions: Some(developer_instructions),
                config: NativeThreadConfigOverrides::from_profile(
                    selected.effort.clone(),
                    fields.native_subagents.as_deref(),
                    true,
                    &[],
                ),
                service_tier: None,
                ephemeral: None,
            })
        }
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex TaskAttempt thread params could not be encoded",
            )
        })?;
        if let Some(config) = &hook_config {
            config.configure(&mut thread_params);
        }
        let response = client
            .call(thread_method, thread_params, Instant::now() + RPC_TIMEOUT)
            .await?;
        if params.native_session.is_some()
            && response
                .get("thread")
                .is_none_or(|thread| thread_state(thread) != "idle")
        {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt resume did not prove the thread idle",
            ));
        }
        let readback: ThreadStartReadback = serde_json::from_value(response).map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt thread response omitted its exact native session",
            )
        })?;
        let native_ref = readback.thread.id;
        if native_ref.trim().is_empty()
            || params
                .native_session
                .as_ref()
                .is_some_and(|expected| expected.native_ref != native_ref)
        {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt thread identity did not match its exact binding",
            ));
        }
        let hooks = if let Some(config) = &hook_config {
            let mut hooks = TaskHooks::read(&client, &native_ref, config).await;
            if params.task_hook_surface == Some(CodexAppServer0174)
                && let Some(expected) = params.task_hook_config
            {
                if config.can_block() && hooks.configuration_digest() != Some(expected) {
                    return Err(Error::new(
                        ErrorCode::ProfileError,
                        "Codex Task Stop hook did not match its qualified thread configuration",
                    ));
                }
                hooks.restrict_to_config(expected);
            }
            Some(hooks)
        } else {
            None
        };
        // The native shell sandbox can deny local IPC. Verify that the
        // separate managed reporting path is usable before sending Task input.
        settle_readiness(Instant::now() + Duration::from_secs(5), async |deadline| {
            let status = Self::read_mcp_status(
                &client,
                &native_ref,
                (mcp_policy == McpPolicy::Minimal).then_some(mcp_allow.as_slice()),
                Some(&server),
                &["swarm_search", "swarm_run"],
                &metadata_secrets,
                Some(deadline),
            )
            .await;
            if status.as_ref().is_err_and(|error| error.code == ErrorCode::Busy) {
                Readiness::Pending(status)
            } else {
                Readiness::Settled(status)
            }
        })
        .await
        .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex omitted the managed reporting inventory"))?
        .map_err(|error| {
            let message = format!(
                "Codex Task reporting could not be qualified: {}. Check the managed Swarm MCP configuration for this route",
                error.message
            );
            error.with_message(message)
        })?;
        let (event_turn, turns) = watch::channel(TaskEventTurn::Idle);
        // A replacement starts idle but keeps the previous transport's
        // acknowledged terminal boundary, which was rechecked before resume.
        let (commit_boundary, completed_turn) = watch::channel(retained_turn.map(str::to_owned));
        let (close_deadline_dispatch, deadline_dispatch_closed) = watch::channel(false);
        let (revoked, network_permission_revoked) = watch::channel(false);
        let (retained, _available) = watch::channel(false);
        let fact_sink = std::sync::Arc::new(TaskFactSink {
            runtime: std::sync::Arc::new(TaskFactRuntime {
                scope: params.scope.clone(),
                limits: params.deadlines,
                daemon_peer: daemon_peer.cloned().ok_or_else(|| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task daemon connection monitor is missing",
                    )
                })?,
                journal: journal.clone(),
                secrets: SecretPolicy::new(secrets.iter()),
                codex_home,
                model_secrets: secrets.clone(),
                progress: eliot_plugin::runtime_progress::RuntimeProgressPulse::default(),
                completed_turn: commit_boundary,
                deadline_dispatch_closed: close_deadline_dispatch,
                network_permission_revoked: revoked,
            }),
            sink: std::sync::Arc::new(eliot_plugin::CommitSink::new(
                peer.clone(),
                initialized.credential.clone(),
            )),
            credential: initialized.credential.clone(),
            retained,
        });
        let event_actor = tokio::spawn(serve_task_facts(
            frames,
            native.stream_state(),
            client.clone(),
            native_ref.clone(),
            turns,
            fact_sink.clone(),
            hooks,
        ));
        Ok(TaskSession {
            start_scope: params.scope.clone(),
            authorized_scope: params.scope.clone(),
            workspace,
            native_scope: native_scope.clone(),
            native_ref: native_ref.clone(),
            selected_model: selected.id,
            selected_effort: selected.effort,
            cyber_access_program,
            native,
            client,
            principal,
            network_permission_revoked,
            resumed: params.native_session.is_some(),
            last_turn: None,
            last_detector_steer: None,
            revision_ack: None,
            launch: params,
            event_turn,
            completed_turn,
            deadline_dispatch_closed,
            event_actor: Some(event_actor),
            fact_sink,
        })
    }

    /// Read-only proof that this TaskAttempt can accept a newer revision at
    /// the current native turn boundary. It deliberately does not mutate the
    /// authorized scope or touch the workspace task file.
    async fn task_revision_ready(&self, raw: &Value) -> Result<Value> {
        let scope: CommandScope = decode(raw, "Codex Task revision-ready scope is invalid")?;
        scope.validate()?;
        let Some(session) = self.task_session.as_ref() else {
            return Ok(json!(false));
        };
        validate_task_owner_scope(&session.start_scope, &scope)?;
        if scope.rev < session.authorized_scope.rev {
            return Ok(json!(false));
        }
        match Self::task_turn_is_terminal(session).await {
            Ok(None | Some(true)) => Ok(json!(true)),
            Ok(Some(false)) | Err(_) => Ok(json!(false)),
        }
    }

    /// Return the exact native session retained by the original start scope.
    /// A missing or mismatched binding is represented as null, never as proof
    /// that the native session is absent.
    fn task_start_readback(&self, raw: &Value) -> Result<Value> {
        let scope: CommandScope = decode(raw, "Codex Task start-readback scope is invalid")?;
        scope.validate()?;
        let Some(session) = self.task_session.as_ref() else {
            return Ok(Value::Null);
        };
        if session.start_scope != scope {
            return Ok(Value::Null);
        }
        serde_json::to_value(TaskNativeSession {
            native_scope: session.native_scope.clone(),
            native_ref: session.native_ref.clone(),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex Task start readback could not be encoded",
            )
        })
    }

    async fn task_turn_is_terminal(session: &TaskSession) -> Result<Option<bool>> {
        let current = session.event_turn.borrow().clone();
        if matches!(current, TaskEventTurn::Pending) {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex Task turn outcome is unresolved",
            ));
        }
        let status = if let TaskEventTurn::Bound { turn_id, .. } = &current {
            let thread_id = session.native_ref.clone();
            let Some(turn) = find_owned_turn(
                &session.client,
                &thread_id,
                turn_id,
                Instant::now() + RPC_TIMEOUT,
            )
            .await?
            else {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Codex Task prior turn was not found in native readback",
                ));
            };
            turn.get("status")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex Task prior turn omitted native status",
                    )
                })?
                .to_owned()
        } else if session.resumed {
            let Some((_, status)) =
                read_latest_turn_status(&session.client, &session.native_ref, None, true).await?
            else {
                return Ok(None);
            };
            status
        } else {
            return Ok(None);
        };
        match status.as_str() {
            "completed" | "interrupted" | "failed" => Ok(Some(match current {
                TaskEventTurn::Bound { turn_id, .. } => {
                    session.completed_turn.borrow().as_ref() == Some(&turn_id)
                }
                _ => true,
            })),
            "inProgress" => Ok(Some(false)),
            _ => Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex Task prior turn has an unrecognized native status",
            )),
        }
    }

    /// Apply a newer Task revision only after the exact prior native turn is
    /// terminal, then
    /// reread the original workspace's task.md and retain its exact ACK.
    async fn task_revision_changed(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let mut raw = raw.clone();
        let credential = raw
            .as_object_mut()
            .and_then(|object| object.remove("task_credential"));
        let params: TaskRevisionChangedParams =
            decode(&raw, "Codex Task revision-changed params are invalid")?;
        params.validate()?;
        let Some(session) = self.task_session.as_ref() else {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex TaskAttempt session has not started",
            ));
        };
        validate_task_owner_scope(&session.start_scope, &params.scope)?;
        if let Some(ack) = &session.revision_ack
            && ack.scope == params.scope
        {
            if ack.task_md_digest == params.task_md_digest {
                return serde_json::to_value(ack).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Codex Task revision ACK could not be encoded",
                    )
                });
            }
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Codex Task revision ACK conflicts with its retained digest",
            ));
        }
        let first_resume_ack = session.resumed
            && session.revision_ack.is_none()
            && session.authorized_scope == session.start_scope
            && params.scope.rev == session.authorized_scope.rev;
        if !first_resume_ack && params.scope.rev <= session.authorized_scope.rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Codex Task revision is not newer than the authorized scope",
            ));
        }
        match Self::task_turn_is_terminal(session).await? {
            None | Some(true) => {}
            Some(false) => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Codex Task revision arrived before the prior native turn reached a terminal boundary",
                ));
            }
        }
        let card = session.workspace.join(".swarm").join("task.md");
        let task_md = tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let mut bytes = Vec::new();
            std::fs::File::open(card)?
                .take(eliot_core::limits::MAX_FRAME_BYTES as u64)
                .read_to_end(&mut bytes)?;
            Ok::<_, std::io::Error>(bytes)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Codex Task card read did not complete"))?
        .map_err(|error| {
            Error::new(
                ErrorCode::NativeReadback,
                format!("Codex Task task.md could not be reread: {error}"),
            )
        })?;
        let digest = eliot_core::task_revision_digest(&task_md);
        if digest != params.task_md_digest {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Codex Task task.md digest does not match the requested revision",
            ));
        }
        if !first_resume_ack {
            if session.principal.is_none() {
                return Err(task_original_account_unproven());
            }
            let credential = credential.as_ref().and_then(Value::as_str).ok_or_else(|| {
                Error::new(ErrorCode::NotAllowed, "Task revision has no new credential")
            })?;
            let mut launch = session.launch.clone();
            launch.scope = params.scope.clone();
            launch.task_credential = credential.to_owned();
            self.replace_task_session(launch, peer).await?;
        }
        let ack = TaskRevisionAck {
            scope: params.scope.clone(),
            task_md_digest: digest,
        };
        let session = self.task_session.as_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex TaskAttempt session disappeared during revision change",
            )
        })?;
        session.authorized_scope = params.scope;
        session.revision_ack = Some(ack.clone());
        serde_json::to_value(ack).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex Task revision ACK could not be encoded",
            )
        })
    }

    async fn replace_task_session(
        &mut self,
        mut launch: TaskAttemptStartParams,
        peer: &PeerClient,
    ) -> Result<&mut TaskSession> {
        let session = self
            .task_session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex Task has no retained Runtime"))?;
        session.require_deadline_turn_authority()?;
        let retained_turn = match &*session.event_turn.borrow() {
            TaskEventTurn::Idle => None,
            TaskEventTurn::Bound { turn_id, .. }
                if session.completed_turn.borrow().as_ref() == Some(turn_id) =>
            {
                Some(turn_id.clone())
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Codex Task replacement requires an acknowledged terminal turn",
                ));
            }
        };
        launch.native_session = Some(TaskNativeSession {
            native_scope: session.native_scope.clone(),
            native_ref: session.native_ref.clone(),
        });
        launch.validate()?;
        let start_scope = session.start_scope.clone();
        let mut replacement = Self::open_task_session(
            self.initialized.as_ref(),
            self.daemon_peer.as_ref(),
            launch,
            &start_scope,
            retained_turn.as_deref(),
            Some(&mut *session),
            peer,
        )
        .await?;
        replacement.start_scope = start_scope;
        replacement.resumed = session.resumed;
        replacement.last_turn = session.last_turn.take();
        replacement.last_detector_steer = session.last_detector_steer.take();
        replacement.revision_ack = session.revision_ack.take();
        *session = replacement;
        Ok(session)
    }

    async fn restart_task_for_input(
        &mut self,
        peer: &PeerClient,
        deadline: Instant,
    ) -> Result<&mut TaskSession> {
        if Instant::now() >= deadline {
            return Err(restart_deadline_error());
        }
        let session = self.task_session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex Task has no retained Runtime",
            )
        })?;
        if session.principal.is_none() {
            return Err(account_unavailable_error());
        }
        let mut launch = session.launch.clone();
        launch.scope = session.authorized_scope.clone();
        let session = timeout_at(deadline, self.replace_task_session(launch, peer))
            .await
            .map_err(|_| restart_deadline_error())?
            .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        Ok(session)
    }

    /// Read-only exact replay of a previously retained revision ACK.
    fn task_revision_readback(&self, raw: &Value) -> Result<Value> {
        let params: TaskRevisionChangedParams =
            decode(raw, "Codex Task revision-readback params are invalid")?;
        params.validate()?;
        let session = self.task_session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex Task revision has no retained Runtime",
            )
        })?;
        validate_task_owner_scope(&session.start_scope, &params.scope)?;
        let Some(ack) = session
            .revision_ack
            .as_ref()
            .filter(|ack| ack.scope.op_id == params.scope.op_id)
        else {
            // The original proof cannot be acquired by a later account read.
            // Replay the refusal after a lost reply, without guessing an ACK.
            if params.scope.rev > session.authorized_scope.rev && session.principal.is_none() {
                return Err(task_original_account_unproven());
            }
            return Ok(Value::Null);
        };
        if ack.scope != params.scope || ack.task_md_digest != params.task_md_digest {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Codex Task revision readback conflicts with its ACK",
            ));
        }
        serde_json::to_value(ack).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex Task revision ACK could not be encoded",
            )
        })
    }

    async fn task_detector_readback(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskDetectorReadbackParams =
            decode(raw, "Codex Task detector readback params are invalid")?;
        params.scope.validate()?;
        if params.op_id.trim().is_empty() || params.previous_turn_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Task detector readback key is invalid",
            ));
        };
        let Some(session) = self.task_session.as_mut() else {
            return Ok(Value::Null);
        };
        validate_task_owner_scope(&session.start_scope, &params.scope)?;
        let Some(receipt) = session.last_detector_steer.as_mut() else {
            return Ok(Value::Null);
        };
        if receipt.scope != params.scope
            || receipt.op_id != params.op_id
            || receipt.previous_turn_id != params.previous_turn_id
        {
            return Ok(Value::Null);
        }
        if let Some(turn_id) = &receipt.turn_id {
            return Ok(json!({"turn_id": turn_id}));
        }
        let unknown = || {
            Error::new(
                ErrorCode::Unknown,
                "Task detector steer was dispatched without a native turn receipt",
            )
        };
        let turn_id = find_task_detector_turn(
            &session.client,
            &session.native_ref,
            &receipt.op_id,
            &receipt.previous_turn_id,
        )
        .await?
        .ok_or_else(unknown)?;
        if session.authorized_scope == receipt.scope
            && matches!(&*session.event_turn.borrow(), TaskEventTurn::Pending)
        {
            session
                .event_turn
                .send(TaskEventTurn::Bound {
                    scope: receipt.scope.clone(),
                    turn_id: turn_id.clone(),
                    started_at: receipt.started_at,
                })
                .map_err(|_| unknown())?;
        }
        session
            .fact_sink
            .retain_correction_receipt(&receipt.scope, receipt.corrections.as_ref(), &turn_id)
            .await?;
        receipt.turn_id = Some(turn_id.clone());
        Ok(json!({"turn_id": turn_id}))
    }

    async fn task_turn_control(&self, raw: &Value) -> Result<Value> {
        let command: TaskTurnCommand = decode(raw, "Codex Task turn control params are invalid")?;
        command.validate()?;
        let session = self.task_session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex TaskAttempt session has not started",
            )
        })?;
        validate_task_owner_scope(&session.start_scope, &command.scope)?;
        if command.runtime_id != session.start_scope.op_id {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Codex Task turn control names a different Runtime",
            ));
        }
        if session.authorized_scope.rev != command.scope.rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Codex Task turn control scope is not the authorized revision",
            ));
        }

        let active = matches!(
            &*session.event_turn.borrow(),
            TaskEventTurn::Bound { scope, turn_id, .. }
                if scope.rev == command.scope.rev && turn_id == &command.turn_id
        ) && session.completed_turn.borrow().as_ref() != Some(&command.turn_id);
        let contains_secret = matches!(&command.action, TaskTurnAction::Steer { text }
            if session.fact_sink.runtime.secrets.contains_native_secret(text));
        let can_send = !contains_secret && session.require_deadline_turn_authority().is_ok();
        let state = if active && can_send {
            let (method, params) = match &command.action {
                TaskTurnAction::Steer { text } => (
                    "turn/steer",
                    serde_json::to_value(NativeTurnSteerParams {
                        expected_turn_id: command.turn_id.clone(),
                        input: vec![NativeUserInput::Text(NativeTextUserInput::text(
                            text.clone(),
                        ))],
                        thread_id: session.native_ref.clone(),
                    })
                    .map_err(|_| {
                        Error::new(ErrorCode::Internal, "Codex Task steer could not be encoded")
                    })?,
                ),
                TaskTurnAction::Interrupt => (
                    "turn/interrupt",
                    task_interrupt_params(&session.native_ref, &command.turn_id)?,
                ),
            };
            let reply = if command.action == TaskTurnAction::Interrupt
                && !session
                    .fact_sink
                    .begin_interrupt(&command.scope.op_id, command.scope.rev, &params)
                    .await?
            {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "Task turn already has a journaled interrupt",
                ))
            } else {
                session
                    .client
                    .call(method, params, Instant::now() + RPC_TIMEOUT)
                    .await
            };
            match reply {
                Ok(value) => {
                    let confirmed = match command.action {
                        TaskTurnAction::Steer { .. } => {
                            serde_json::from_value::<NativeTurnSteerResponse>(value)
                                .is_ok_and(|reply| reply.turn_id == command.turn_id)
                        }
                        TaskTurnAction::Interrupt => value == json!({}),
                    };
                    if confirmed {
                        TaskTurnControlState::Applied
                    } else {
                        TaskTurnControlState::Unknown
                    }
                }
                Err(error)
                    if error.code == ErrorCode::Unsupported
                        || (error.code == ErrorCode::NativeNotDispatched
                            && matches!(command.action, TaskTurnAction::Steer { .. }))
                        || error.failure_where.as_deref()
                            == Some("plugin.codex.native.response.method_not_found") =>
                {
                    TaskTurnControlState::Unsupported
                }
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::NativeNotDispatched
                            | ErrorCode::NativeRejected
                            | ErrorCode::FrameTooLarge
                            | ErrorCode::Busy
                    ) =>
                {
                    TaskTurnControlState::Refused
                }
                Err(_) => TaskTurnControlState::Unknown,
            }
        } else if !active && can_send && matches!(command.action, TaskTurnAction::Steer { .. }) {
            TaskTurnControlState::Unsupported
        } else {
            TaskTurnControlState::Refused
        };
        let receipt = TaskTurnControlReceipt {
            scope: command.scope,
            turn_id: command.turn_id,
            state,
            terminal_outcome: None,
        };
        if state != TaskTurnControlState::Unknown {
            session
                .fact_sink
                .retain(
                    &session.authorized_scope,
                    eliot_core::NativeEvent {
                        kind: "turn.notice".to_owned(),
                        native_id: receipt.native_id(),
                        data: receipt.source_data()?,
                        ts: None,
                    },
                )
                .await?;
        }
        serde_json::to_value(receipt).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex Task turn receipt could not be encoded",
            )
        })
    }

    async fn task_check_effort(&self, raw: &Value) -> Result<Value> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Check {
            scope: CommandScope,
            effort: String,
        }
        let request: Check = decode(raw, "Codex Task effort check binding is invalid")?;
        let session = self.task_session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex TaskAttempt session has not started",
            )
        })?;
        validate_task_owner_scope(&session.start_scope, &request.scope)?;
        if session.authorized_scope.rev != request.scope.rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task revision has not reached its safe boundary",
            ));
        }
        let catalogue = discover_models(&session.client).await?;
        verify_catalogue_effort(
            catalogue
                .iter()
                .find(|entry| entry.id == session.selected_model),
            &request.effort,
            false,
        )?;
        Ok(json!({"scope": request.scope, "effort": request.effort}))
    }

    async fn task_initial_send(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let restart_by = Instant::now() + TASK_RESTART_BUDGET;
        let params: TaskAttemptInitialSendParams =
            decode(raw, "Codex TaskAttempt initial-send params are invalid")?;
        params.validate()?;
        if params.next_turn_op_id.is_some() {
            return self.task_detector_steer(params, peer, restart_by).await;
        }
        let session = self.task_session.as_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex TaskAttempt session has not started",
            )
        })?;
        let input_digest = eliot_core::api::inference::sha256_hex(
            json!([
                params.text,
                params.config,
                params.corrections,
                params.correction_texts
            ])
            .to_string()
            .as_bytes(),
        );
        if let Some(existing) = session
            .last_turn
            .as_ref()
            .filter(|receipt| receipt.scope == params.scope)
        {
            if existing.input_digest != input_digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Codex TaskAttempt initial turn replay has different input",
                ));
            }
            if let Some(turn_id) = &existing.turn_id {
                return Ok(json!({"turn_id": turn_id}));
            }
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex TaskAttempt initial turn was already dispatched or is unresolved",
            ));
        }
        if session.authorized_scope != params.scope {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Codex TaskAttempt initial-send scope does not match its authorized revision",
            ));
        }
        session.require_deadline_turn_authority()?;
        let session = if session.restart_required() {
            self.restart_task_for_input(peer, restart_by).await?
        } else {
            session
        };
        let encoded = serde_json::to_value(NativeTurnStartParams {
            thread_id: session.native_ref.clone(),
            input: task_native_input(params.text, params.correction_texts),
            cwd: None,
            model: Some(session.selected_model.clone()),
            cyber_access_program: session.cyber_access_program,
            effort: params
                .config
                .effort_override
                .or_else(|| session.selected_effort.clone()),
            collaboration_mode: None,
            sandbox_policy: None,
            client_user_message_id: params
                .corrections
                .as_ref()
                .map(|input| input.operation_id.clone()),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex TaskAttempt initial-turn params could not be encoded",
            )
        })?;
        let started_at = events::task_clock_now()?;
        let previous_turn = session.event_turn.borrow().clone();
        session
            .event_turn
            .send(TaskEventTurn::Pending)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task fact source closed before the turn clock was bound",
                )
            })?;
        let previous_receipt = session.last_turn.replace(TaskInitialTurn {
            scope: params.scope.clone(),
            input_digest,
            turn_id: None,
        });
        let turn = match session
            .client
            .call("turn/start", encoded, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Err(error) if error.code == ErrorCode::NativeNotDispatched => {
                // Nothing reached Codex: a retry or the next revision starts clean.
                session.last_turn = previous_receipt;
                session.event_turn.send_replace(previous_turn);
                return Err(error);
            }
            result => result?,
        };
        let turn: NativeTurnStartResponse = serde_json::from_value(turn).map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt initial turn omitted its exact turn identity",
            )
        })?;
        if turn.turn.id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt initial turn returned an empty identity",
            ));
        }
        let turn_id = turn.turn.id;
        session
            .last_turn
            .as_mut()
            .expect("initial receipt inserted above")
            .turn_id = Some(turn_id.clone());
        let bound = session
            .event_turn
            .send(TaskEventTurn::Bound {
                scope: params.scope.clone(),
                turn_id: turn_id.clone(),
                started_at,
            })
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Task fact source closed after turn dispatch",
                )
            });
        session
            .fact_sink
            .retain_correction_receipt(&params.scope, params.corrections.as_ref(), &turn_id)
            .await?;
        bound?;
        Ok(json!({"turn_id": turn_id}))
    }

    async fn task_detector_steer(
        &mut self,
        params: TaskAttemptInitialSendParams,
        peer: &PeerClient,
        restart_by: Instant,
    ) -> Result<Value> {
        let session = self.task_session.as_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex TaskAttempt session has not started",
            )
        })?;
        let op_id = params.next_turn_op_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "Task detector steer omitted operation ID",
            )
        })?;
        let previous_turn_id = params.previous_turn_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "Task detector steer omitted prior turn ID",
            )
        })?;
        validate_task_owner_scope(&session.start_scope, &params.scope)?;
        if session.authorized_scope != params.scope {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task detector steer scope does not match its authorized revision",
            ));
        }
        let input_digest = eliot_core::api::inference::sha256_hex(
            json!([
                params.text,
                params.config,
                params.corrections,
                params.correction_texts
            ])
            .to_string()
            .as_bytes(),
        );
        if let Some(existing) = session
            .last_detector_steer
            .as_ref()
            .filter(|receipt| receipt.op_id == op_id)
        {
            if existing.scope != params.scope
                || existing.op_id != op_id
                || existing.previous_turn_id != previous_turn_id
            {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "another Task detector steer already owns the native receipt",
                ));
            }
            if existing.input_digest != input_digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task detector steer replay has different input",
                ));
            }
            return existing
                .turn_id
                .as_ref()
                .map(|turn_id| json!({"turn_id": turn_id}))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Task detector steer was already dispatched or is unresolved",
                    )
                });
        }
        let prior = find_owned_turn(
            &session.client,
            &session.native_ref,
            &previous_turn_id,
            Instant::now() + RPC_TIMEOUT,
        )
        .await?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Task detector prior turn was not found in native readback",
            )
        })?;
        let status = prior.get("status").and_then(Value::as_str).ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Task detector prior turn omitted native status",
            )
        })?;
        if !matches!(status, "completed" | "interrupted" | "failed") {
            return Err(Error::new(
                ErrorCode::BadState,
                "Task detector prior turn is not terminal",
            ));
        }
        let prior_is_current = match &*session.event_turn.borrow() {
            TaskEventTurn::Bound { turn_id, .. } => turn_id == &previous_turn_id,
            TaskEventTurn::Idle => {
                session.completed_turn.borrow().as_ref() == Some(&previous_turn_id)
            }
            TaskEventTurn::Pending => false,
        };
        if !prior_is_current {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Task detector steer no longer names the current turn",
            ));
        }
        tokio::time::timeout_at(
            Instant::now() + RPC_TIMEOUT,
            session
                .completed_turn
                .wait_for(|finished| finished.as_ref() == Some(&previous_turn_id)),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Task prior completion was not acknowledged",
            )
        })?
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Task source closed before acknowledging completion",
            )
        })?;
        session.require_deadline_turn_authority()?;
        let session = if session.restart_required() {
            self.restart_task_for_input(peer, restart_by).await?
        } else {
            session
        };
        let encoded = serde_json::to_value(NativeTurnStartParams {
            thread_id: session.native_ref.clone(),
            input: task_native_input(params.text, params.correction_texts),
            cwd: None,
            model: Some(session.selected_model.clone()),
            cyber_access_program: session.cyber_access_program,
            effort: params
                .config
                .effort_override
                .or_else(|| session.selected_effort.clone()),
            collaboration_mode: None,
            sandbox_policy: None,
            client_user_message_id: Some(op_id.clone()),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Task detector steer params could not be encoded",
            )
        })?;
        let started_at = events::task_clock_now()?;
        let previous = session.event_turn.borrow().clone();
        session
            .event_turn
            .send(TaskEventTurn::Pending)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task fact source closed before detector steer",
                )
            })?;
        let previous_steer = session.last_detector_steer.replace(TaskDetectorSteer {
            scope: params.scope.clone(),
            op_id,
            previous_turn_id,
            input_digest,
            corrections: params.corrections.clone(),
            started_at,
            turn_id: None,
        });
        let turn = match session
            .client
            .call("turn/start", encoded, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Err(error) if error.code == ErrorCode::NativeNotDispatched => {
                session.last_detector_steer = previous_steer;
                session.event_turn.send_replace(previous);
                return Err(error);
            }
            result => result?,
        };
        let turn: NativeTurnStartResponse = serde_json::from_value(turn).map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Task detector steer omitted its exact turn identity",
            )
        })?;
        if turn.turn.id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Task detector steer returned an empty identity",
            ));
        }
        let turn_id = turn.turn.id;
        let bound = session
            .event_turn
            .send(TaskEventTurn::Bound {
                scope: params.scope.clone(),
                turn_id: turn_id.clone(),
                started_at,
            })
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Task fact source closed after detector dispatch",
                )
            });
        session
            .fact_sink
            .retain_correction_receipt(&params.scope, params.corrections.as_ref(), &turn_id)
            .await?;
        session
            .last_detector_steer
            .as_mut()
            .expect("detector receipt inserted above")
            .turn_id = Some(turn_id.clone());
        bound?;
        Ok(json!({"turn_id": turn_id}))
    }

    async fn start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        if self.observer.is_some() || self.failed_attach.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "an observer cannot start a controlled session",
            ));
        }
        let params: AgentStartParams = decode(raw, "Codex agent.start params are invalid")?;
        params.validate()?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        // The daemon sends agent.start exactly once per freshly spawned plugin
        // process: a bound or settled plugin never starts again.
        if self.session.is_some() || self.failed_start.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex plugin already received agent.start",
            ));
        }
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        let plan = match validate_start_plan(&params, initialized) {
            Ok(plan) => plan,
            // Plan validation precedes native spawn. The host can settle the
            // refusal after proving this plugin exited.
            Err(error) if params.resume_from.is_some() => {
                return eliot_plugin::start_classification::start_failure(
                    &params,
                    "codex",
                    "resume_preflight",
                    eliot_plugin::start_classification::StartPoint::BeforeSpawn,
                    error,
                    None,
                    None,
                );
            }
            Err(error) => return Err(error),
        };
        let session = self.spawn_owned_session(&plan, &params, peer).await?;

        self.dispatch_thread_start(session, params, plan).await
    }

    fn pending_resume_binding(&self, raw: &Value) -> Result<ArchivedResumeBinding> {
        let binding: ArchivedResumeBinding =
            decode(raw, "Codex archived Resume binding is invalid")?;
        if self
            .pending_resume
            .as_ref()
            .is_none_or(|prepared| !prepared.matches(&binding))
            || self
                .session
                .as_ref()
                .is_none_or(|session| session.phase != SessionPhase::Unknown)
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex has no matching pending Resume",
            ));
        }
        Ok(binding)
    }

    async fn native_unarchive(&self, raw: &Value) -> Result<Value> {
        let binding = self.pending_resume_binding(raw)?;
        let session = self
            .session
            .as_ref()
            .expect("validated pending Resume owns a session");
        let thread_id = &binding.native_ref;
        let params =
            serde_json::to_value(NativeThreadUnarchiveParams { thread_id }).map_err(|_| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Codex unarchive params could not be encoded",
                )
            })?;
        let reply = session
            .native_client
            .call("thread/unarchive", params, Instant::now() + RPC_TIMEOUT)
            .await
            .map_err(|error| {
                if error.failure_where.as_deref()
                    == Some("plugin.codex.native.response.method_not_found")
                    || native_no_write(error.code.as_str())
                {
                    error.with_code(ErrorCode::NativeNotDispatched)
                } else {
                    contextual_error(
                        error,
                        ErrorCode::Unknown,
                        "Codex thread/unarchive outcome is unproven",
                    )
                }
            })?;
        if reply.pointer("/thread/id").and_then(Value::as_str) != Some(thread_id) {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex thread/unarchive did not acknowledge the exact thread",
            ));
        }
        Ok(json!(binding))
    }

    async fn continue_start(&mut self, raw: &Value) -> Result<Value> {
        self.pending_resume_binding(raw)?;
        let prepared = *self
            .pending_resume
            .take()
            .expect("validated pending Resume");
        let session = self
            .session
            .take()
            .expect("validated pending Resume owns a session");
        self.open_prepared_thread(session, prepared).await
    }
    async fn start_agent_runtime_monitor(
        &self,
        params: &AgentStartParams,
        retained: Option<eliot_plugin::peer::journal::Journal>,
    ) -> Result<Option<AgentDeadlineGuard>> {
        let Some(limits) = params.deadlines else {
            return Ok(None);
        };
        let journal = match retained {
            Some(journal) => journal,
            None => self.open_agent_runtime_journal(params).await?,
        };
        let daemon = self.daemon_peer.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::TransportClosed,
                "Codex daemon connection monitor is missing",
            )
        })?;
        let (activity, observed) = watch::channel(events::AgentDeadlineActivity::Idle);
        let (closed, dispatch_closed) = watch::channel(false);
        let start_op_id = params.command_id.clone();
        let worker = tokio::spawn(async move {
            let result =
                watch_agent_runtime(limits, start_op_id, journal, observed, daemon, &closed).await;
            closed.send_replace(true);
            result
        });
        Ok(Some(AgentDeadlineGuard {
            activity,
            dispatch_closed,
            worker,
        }))
    }

    async fn open_agent_runtime_journal(
        &self,
        params: &AgentStartParams,
    ) -> Result<eliot_plugin::peer::journal::Journal> {
        let root = self
            .initialized
            .as_ref()
            .and_then(|value| value.journal_root.as_deref())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex Agent deadline journal root is missing",
                )
            })?;
        let binding = eliot_plugin::peer::journal::Binding {
            scope: eliot_core::ExecutionScope::AgentGeneration {
                agent_id: params.agent_id.clone(),
                generation: params.generation,
            },
            start_op_id: params.command_id.clone(),
            start_rev: None,
        };
        eliot_plugin::peer::journal::Journal::open(binding.path(root)?, binding, false)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex Agent deadline journal is missing",
                )
            })
    }

    /// Spawn the owned Codex worker from the validated plan: enumerate the
    /// launch surface, spawn and register the native process. The returned session
    /// owns its child; a registration failure retains the settled outcome.
    async fn spawn_owned_session(
        &mut self,
        plan: &ValidatedStartPlan,
        params: &AgentStartParams,
        peer: &PeerClient,
    ) -> Result<AgentSession> {
        // Both policies enumerate the worker-visible native MCP surface,
        // then suppress with transport-carrying `enabled=false` overrides.
        // A bare `enabled=false` breaks the native bootstrap for
        // project/plugin names (verified on 0.167.1), so each disable
        // re-emits the enumerated `command`/`url`. Plugin-backed builtin
        // servers never appear in `mcp_servers`, so each suppressed plugin
        // takes its own `plugins.<id>.enabled=false` override, and the
        // ChatGPT-backed Apps runtime (likewise absent from `mcp_servers`)
        // takes a synthetic transport-carrying disable. Minimal fresh
        // launches reuse the surface frozen with store selection before
        // dispatch (allow-listed servers persist there by name only, and
        // an allow-listed owner-identity entry is rejected at freeze
        // time); minimal resumes enumerate afresh against the retained
        // store. Inherit enumerates afresh in both cases and keeps the
        // additive behavior except owner Swarm entries: every enumerated
        // entry that carries the owner Swarm identity by transport is
        // always suppressed, so a worker can never talk to the owner's
        // daemon with the owner's identity in either policy, whatever the
        // entry is named. An allow-listed name that matches the identity
        // is rejected at launch instead of re-admitted.
        let controller_executable = plan.swarm_executable.to_str();
        let (mcp_disables, plugin_disables) = if plan.mcp_policy == McpPolicy::Minimal {
            let surface = if plan.resume_subject.is_none() {
                crate::discovery::frozen_mcp_surface(&plan.profile, &params.command_id)?
            } else {
                let probe = NativeLaunch {
                    program: plan.program.clone(),
                    args: plan
                        .route
                        .args_with_native_subagents(plan.native_subagents.as_deref())?,
                    cwd: plan.workspace.clone(),
                    environment: plan.environment.clone(),
                };
                crate::discovery::read_effective_mcp_surface(
                    &probe,
                    &plan.frozen_store,
                    &plan.metadata_secrets,
                    &plan.secrets,
                    Instant::now() + RPC_TIMEOUT,
                )
                .await
                .map_err(|error| {
                    pre_dispatch_read_error(
                        error,
                        ErrorCode::ProfileError,
                        "Codex minimal MCP server enumeration failed before worker spawn",
                    )
                })?
            };
            let mut disables = compute_disables(
                &surface.servers,
                &plan.mcp_allow,
                &plan.mcp_server_name,
                &plan.metadata_secrets,
                controller_executable,
                plan.mcp_cloud_hostname.as_deref(),
            )?;
            if let Some(apps) = synthetic_apps_disable(&plan.mcp_allow) {
                disables.push(apps);
            }
            let plugins = compute_plugin_disables(&surface.plugins, &plan.mcp_allow)?;
            for stub in synthetic_swarm_owner_disables() {
                if !disables.iter().any(|kept| kept.name == stub.name) {
                    disables.push(stub);
                }
            }
            (disables, plugins)
        } else {
            let probe = NativeLaunch {
                program: plan.program.clone(),
                args: plan
                    .route
                    .args_with_native_subagents(plan.native_subagents.as_deref())?,
                cwd: plan.workspace.clone(),
                environment: plan.environment.clone(),
            };
            let surface = crate::discovery::read_effective_mcp_surface(
                &probe,
                &plan.frozen_store,
                &plan.metadata_secrets,
                &plan.secrets,
                Instant::now() + RPC_TIMEOUT,
            )
            .await
            .map_err(|error| {
                pre_dispatch_read_error(
                    error,
                    ErrorCode::ProfileError,
                    "Codex MCP server enumeration failed before worker spawn",
                )
            })?;
            let mut disables = compute_owner_disables(
                &surface.servers,
                &plan.mcp_server_name,
                controller_executable,
                plan.mcp_cloud_hostname.as_deref(),
                &plan.metadata_secrets,
            )?;
            for stub in synthetic_swarm_owner_disables() {
                if !disables.iter().any(|kept| kept.name == stub.name) {
                    disables.push(stub);
                }
            }
            (disables, Vec::new())
        };
        let launch = NativeLaunch {
            program: plan.program.clone(),
            args: plan.route.args_with_agent_mcp(
                &plan.mcp_server_name,
                &plan.swarm_executable,
                &plan.data_dir,
                &plan.mcp_cwd,
                plan.agent_mcp_url.as_deref(),
                &params.agent_id,
                params.generation,
                &mcp_disables,
                &plugin_disables,
                plan.native_subagents.as_deref(),
                plan.provider_probe,
                crate::instructions::project_doc_override(&plan.profile),
            )?,
            cwd: plan.workspace.clone(),
            environment: plan.environment.clone(),
        };
        let launch = command_launch(crate::discovery::pinned_launch_for_binding(
            &launch,
            &plan.frozen_store,
        )?)?;
        let mut native = NativeProcess::spawn_backpressured(
            launch.clone(),
            SecretPolicy::new(plan.secrets.iter().cloned()),
        )
        .await?;
        let frames = native.take_frames()?;
        let stream = native.stream_state();
        let native_client = native.client();
        let journal = if self.detached {
            Some(self.open_agent_runtime_journal(params).await?)
        } else {
            None
        };
        let deadlines = self
            .start_agent_runtime_monitor(params, journal.clone())
            .await?;
        let events = events::spawn(
            frames,
            stream,
            native_client.clone(),
            peer.clone(),
            EventConfig {
                credential: plan.credential.clone(),
                agent_id: params.agent_id.clone(),
                generation: params.generation,
                secrets: plan.secrets.clone(),
                native_scope: String::new(),
                codex_home: None,
                publish_account_quota: matches!(&plan.route, CodexRoute::Direct),
                deadline_activity: deadlines.as_ref().map(|deadline| deadline.activity.clone()),
                runtime_source: journal.zip(self.daemon_peer.clone()),
            },
        );
        let mut session = AgentSession {
            agent_id: params.agent_id.clone(),
            generation: params.generation,
            start_command_id: params.command_id.clone(),
            phase: SessionPhase::Unknown,
            thread_id: None,
            native_scope: String::new(),
            selected_model: String::new(),
            cyber_access_program: plan.cyber_access_program,
            selected_effort: None,
            native_effort: None,
            collaboration_mode: plan.collaboration_mode,
            secrets: plan.secrets.clone(),
            native,
            native_client,
            launch,
            principal: None,
            restart: None,
            events,
            deadlines,
            current_turn: None,
            stop_command_id: None,
        };

        if let Err(error) = register_native_process(
            peer,
            &plan.credential,
            &session.agent_id,
            session.generation,
            session.native.pid(),
            "Codex",
            "app-server",
            "thread",
            RPC_TIMEOUT,
        )
        .await
        {
            session.events.close().await;
            if session
                .native
                .terminate(true, Instant::now() + RPC_TIMEOUT)
                .await
                .is_err()
            {
                self.session = Some(session);
                let message = format!(
                    "{}; owned app-server cleanup is unconfirmed; no thread or input was sent",
                    error.message
                );
                return Err(contextual_error(error, ErrorCode::Unknown, message));
            }
            let error = session.native_client.diagnostic_error(error);
            self.failed_start = Some(FailedStart);
            return Err(error);
        }
        Ok(session)
    }

    /// Dispatch thread start or resume on the spawned worker: native
    /// initialize, resume scope and preflight, thread dispatch and exact
    /// thread-identity readback. Uncertain native effects are kept
    /// unknown and never replayed.
    async fn dispatch_thread_start(
        &mut self,
        mut session: AgentSession,
        params: AgentStartParams,
        plan: ValidatedStartPlan,
    ) -> Result<Value> {
        let (selected, native_scope, codex_home) = match Self::initialize_native(
            &session.native_client,
            &plan.workspace,
            plan.requested_model.as_deref(),
            plan.daemon_model.as_deref(),
            plan.requested_effort.as_deref(),
            plan.collaboration_mode.is_some(),
            NativeStartContext {
                route: &plan.route,
                store: &plan.frozen_store,
                catalogue_digest: plan.catalogue_digest.as_deref(),
                metadata_secrets: &plan.metadata_secrets,
                resuming: plan.resume_subject.is_some(),
                cyber_access_program: plan.cyber_access_program,
            },
        )
        .await
        {
            Ok(selected) => selected,
            Err(error) => {
                let error = discard_failed_start(&mut session, error).await;
                return self.settle_pre_dispatch_outcome(
                    session,
                    &params,
                    error,
                    "owned app-server cleanup is unconfirmed; no thread or input was sent",
                );
            }
        };
        if let Err(error) = session.events.set_codex_home(codex_home).await {
            let error = discard_failed_start(&mut session, error).await;
            return self.settle_pre_dispatch_outcome(
                session,
                &params,
                error,
                "owned app-server cleanup is unconfirmed; no thread or input was sent",
            );
        }
        session.selected_model = selected.id.clone();
        session.selected_effort = selected.effort.clone();
        session.native_scope = native_scope;
        session.principal = prove_current_principal(&session.native_client, &plan.route)
            .await
            .ok()
            .flatten();

        #[cfg(windows)]
        if plan.sandbox_mode == NativeSandboxMode::WorkspaceWrite
            && let Err(error) = verify_windows_sandbox_ready(&session.native_client).await
        {
            let error = discard_failed_start(&mut session, error).await;
            return self.settle_pre_dispatch_outcome(
                session,
                &params,
                error,
                "owned app-server cleanup is unconfirmed; no thread or input was sent",
            );
        }

        if let Some(subject) = &plan.resume_subject {
            if subject.native_scope != session.native_scope {
                let error = discard_failed_start(
                    &mut session,
                    Error::new(
                        ErrorCode::ProfileError,
                        "Codex resume subject is outside the authenticated native scope",
                    ),
                )
                .await;
                return self.settle_pre_dispatch_outcome(
                    session,
                    &params,
                    error,
                    "owned app-server cleanup is unconfirmed; no thread/resume or input was sent",
                );
            }
            session.thread_id = Some(subject.native_ref.clone());
        }

        self.open_prepared_thread(
            session,
            PreparedThread {
                params,
                plan,
                selected,
            },
        )
        .await
    }

    async fn open_prepared_thread(
        &mut self,
        mut session: AgentSession,
        prepared: PreparedThread,
    ) -> Result<Value> {
        let PreparedThread {
            params,
            plan,
            selected,
        } = prepared;
        if let Some(subject) = &plan.resume_subject
            && let Err(error) = verify_resume_preflight(
                &session.native_client,
                &subject.native_ref,
                subject.retained_turn.as_deref(),
                subject.retained_turn_unknown,
            )
            .await
        {
            let message = format!(
                "Codex resume preflight failed before thread/resume dispatch: {}",
                error.message
            );
            // Only prerequisite reads ran; native thread effects were not dispatched.
            let error = pre_dispatch_read_error(error, ErrorCode::NativeReadback, &message);
            let error = discard_failed_start(&mut session, error).await;
            return self.settle_pre_dispatch_outcome(
                session,
                &params,
                error,
                "owned app-server cleanup is unconfirmed; no thread/resume or input was sent",
            );
        }
        // rust-v0.167.1 Config::multi_agent_version_override requires agents.enabled=false
        // and multi_agent_v2=false: model metadata can bypass multi_agent=false alone.
        // Apply the documented dotted config overrides to every start and resume,
        // including profiles that preserve the native reasoning-effort default.
        let thread_config = NativeThreadConfigOverrides::from_profile(
            selected.effort.clone(),
            plan.native_subagents.as_deref(),
            params.pass_agent_identity_to_shell.unwrap_or(true),
            &params.commit_roots,
        );
        let (thread_method, params_value) = if let Some(subject) = &plan.resume_subject {
            (
                "thread/resume",
                agent_resume_params(
                    &plan,
                    &params,
                    &selected.id,
                    &subject.native_ref,
                    thread_config,
                )?,
            )
        } else {
            let params = NativeThreadStartParams {
                cwd: Some(plan.workspace.to_string_lossy().into_owned()),
                model: Some(selected.id.clone()),
                model_provider: Some(plan.route.provider().to_owned()),
                sandbox: Some(plan.sandbox_mode),
                approval_policy: Some(json!(plan.approval_policy.clone())),
                developer_instructions: params.owner_rules.clone(),
                config: thread_config,
                service_tier: None,
                ephemeral: None,
            };
            (
                "thread/start",
                serde_json::to_value(params).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Codex thread/start params could not be encoded",
                    )
                })?,
            )
        };
        let response_value = match session
            .native_client
            .call(thread_method, params_value, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Ok(value) => value,
            Err(error)
                if let Some(subject) = plan.resume_subject.as_ref()
                    && is_archive_refusal(&error, &subject.native_ref) =>
            {
                let binding = ArchivedResumeBinding {
                    agent_id: params.agent_id.clone(),
                    generation: params.generation,
                    command_id: params.command_id.clone(),
                    native_ref: subject.native_ref.clone(),
                };
                self.session = Some(session);
                self.pending_resume = Some(Box::new(PreparedThread {
                    params,
                    plan,
                    selected,
                }));
                return Ok(json!(AgentStartBlocker::NativeSessionArchived(binding)));
            }
            Err(error) if error.code == ErrorCode::NativeRejected => {
                let error = discard_failed_start(&mut session, error).await;
                self.failed_start = Some(FailedStart);
                return Err(error);
            }
            Err(error) if native_no_write(error.code.as_str()) => {
                let message = format!("Codex {thread_method} was not dispatched");
                let code = error.code.clone();
                let error = contextual_error(error, code, message);
                let error = discard_failed_start(&mut session, error).await;
                self.failed_start = Some(FailedStart);
                return Err(error);
            }
            Err(error) => {
                self.session = Some(session);
                return Err(contextual_error(
                    error,
                    ErrorCode::Unknown,
                    format!(
                        "Codex {thread_method} may have changed native state; it will not be repeated"
                    ),
                ));
            }
        };
        let readback: ThreadStartReadback = match serde_json::from_value::<ThreadStartReadback>(
            response_value.clone(),
        ) {
            Ok(readback)
                if !readback.thread.id.trim().is_empty()
                    && plan
                        .resume_subject
                        .as_ref()
                        .is_none_or(|subject| subject.native_ref == readback.thread.id) =>
            {
                readback
            }
            _ => {
                if let Some(thread_id) = response_value
                    .get("thread")
                    .and_then(|thread| thread.get("id"))
                    .and_then(Value::as_str)
                {
                    session.thread_id = Some(thread_id.to_owned());
                }
                self.session = Some(session);
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "Codex {thread_method} returned without the exact expected thread identity"
                    ),
                ));
            }
        };
        session.thread_id = Some(readback.thread.id.clone());
        // Remember the actual native selection for collaboration settings
        // replacement (see send_command); effective reporting uses this
        // same readback value, never a fabricated effort.
        session.native_effort = readback.reasoning_effort.clone();
        if plan.resume_subject.is_some()
            && response_value
                .get("thread")
                .is_none_or(|thread| thread_state(thread) != "idle")
        {
            self.session = Some(session);
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex thread/resume did not prove the resumed thread idle; no input was sent",
            ));
        }
        self.settle_start_readiness(session, params, plan, readback, selected)
            .await
    }

    /// Settle start readiness for the dispatched thread: deliver the
    /// coordination skill, read back the MCP inventory, verify the
    /// effective profile against the frozen plan, commit ready and report.
    async fn settle_start_readiness(
        &mut self,
        mut session: AgentSession,
        params: AgentStartParams,
        plan: ValidatedStartPlan,
        readback: ThreadStartReadback,
        selected: SelectedModel,
    ) -> Result<Value> {
        let SelectedModel {
            id: selected_model,
            effort: selected_effort,
            catalogue_omits_model,
        } = selected;
        if !sandbox_matches(
            &readback.sandbox,
            &plan.permissions,
            &plan.workspace,
            &params.commit_roots,
        ) {
            let actual = readback
                .sandbox
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("unavailable");
            let network = readback
                .sandbox
                .get("networkAccess")
                .and_then(Value::as_bool)
                .map_or_else(String::new, |value| format!(" (networkAccess={value})"));
            let error = discard_failed_start(
                &mut session,
                Error::new(
                    ErrorCode::ProfileError,
                    format!(
                        "Codex returned sandbox type {actual:?}{network} with a policy that does not match the requested {:?} permissions",
                        plan.permissions
                    ),
                )
                .with_where("plugin.codex.start.sandbox_readback")
                .with_origin(
                    eliot_core::FailureOrigin::Harness,
                    "native thread readback disagreed with the frozen sandbox policy",
                ),
            )
            .await;
            if session.phase == SessionPhase::Unknown {
                self.session = Some(session);
                return Err(unconfirmed_start_cleanup_error(
                    error,
                    "owned app-server cleanup is unconfirmed; no input was sent",
                ));
            }
            let mut failure = eliot_plugin::session::failed_start_value(&params, error);
            failure["native_scope"] = json!(session.native_scope);
            failure["native_ref"] = json!(readback.thread.id);
            self.failed_start = Some(FailedStart);
            return Ok(failure);
        }
        // Expose the daemon-materialized coordination skill before any
        // input is sent: without it the Agent would start believing it has
        // no skill. The roots replace nothing on disk; a failed delivery
        // fails the start like any rejected dispatch.
        if !plan.provider_probe
            && let Err(error) = deliver_swarm_skill(&session.native_client, &plan.data_dir).await
        {
            let error = discard_failed_start(&mut session, error).await;
            self.failed_start = Some(FailedStart);
            return Err(error);
        }
        // Requested vs observed MCP surface: read the thread-scoped
        // `mcpServerStatus/list` inventory now that the owned thread is
        // loaded (pre-thread runtimes are unavailable per the installed
        // schema, so this read cannot move earlier). Minimal fails closed
        // here when the surface is unverifiable, shows an enabled
        // non-allowed server, or omits the Agent-scoped server; inherit
        // performs no inventory readback and reports the set as unknown
        // instead of echoing the requested set. No input has been sent: the
        // thread is empty, and a failed start settles deterministically
        // like any rejected dispatch.
        let mcp_readback = if plan.mcp_policy == McpPolicy::Minimal {
            match Self::read_mcp_status(
                &session.native_client,
                &readback.thread.id,
                Some(&plan.mcp_allow),
                (!plan.provider_probe).then_some(plan.mcp_server_name.as_str()),
                &[],
                &plan.metadata_secrets,
                None,
            )
            .await
            {
                Ok(inventory) => inventory,
                Err(error) => {
                    let error = discard_failed_start(&mut session, error).await;
                    self.failed_start = Some(FailedStart);
                    return Err(error);
                }
            }
        } else {
            // Inherit keeps the exact previous startup path: no inventory
            // RPCs. Each inventory RPC owns up to the whole outer
            // `agent.start` budget, so even an optional read regresses
            // default startup; the set stays unknown instead.
            McpReadback::unverified()
        };
        // Only a requested effort is verified/enforced. An omitted effort
        // leaves the native default in `effective.effort`, reported
        // separately from `requested.effort` (null).
        let effort_verified = plan.route.requires_chatgpt()
            && selected_effort.is_some()
            && readback
                .reasoning_effort
                .as_deref()
                .is_some_and(|effort| Some(effort) == selected_effort.as_deref());
        // The thread request always names the selected model (the requested
        // one, or the catalogue default), so its echo proves the native
        // admission of that model.
        let model_verified = readback.model == selected_model;
        // Names only from the native inventory; `None` stays null so an
        // unobserved surface is never reported as an observed one.
        let mcp_servers = mcp_readback
            .servers
            .map(|servers| Value::Array(servers.into_iter().map(Value::String).collect()))
            .unwrap_or(Value::Null);
        let effective = json!({
            "model": readback.model.clone(),
            "model_provider": readback.model_provider.clone(),
            "cwd": readback.cwd.clone(),
            "permissions": readback.sandbox.clone(),
            "approval_policy": readback.approval_policy.clone(),
            "effort": readback.reasoning_effort.clone(),
            "model_verified": model_verified,
            "effort_verified": effort_verified,
            "mcp_policy": plan.mcp_policy.as_str(),
            "mcp_servers": mcp_servers,
            "mcp_servers_verified": mcp_readback.verified,
        });
        let effective = with_model_catalogue_diagnostic(effective, catalogue_omits_model);
        let effective = with_context_points(
            effective,
            &[InjectPoint::NextInput, InjectPoint::ActiveTurn],
        );
        // An omitted request accepts the native-selected model as
        // effective; an explicit request must match exactly.
        let settings_match = agent_settings_match(
            &plan,
            &readback,
            &selected_model,
            selected_effort.as_deref(),
        );
        if let Err(error) = session
            .events
            .ready(
                session.native_scope.clone(),
                readback.thread.id.clone(),
                effective.clone(),
            )
            .await
        {
            session.phase = SessionPhase::Unknown;
            self.session = Some(session);
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "Codex thread is known but session.ready was not acknowledged: {}",
                    error.message
                ),
            ));
        }
        if !settings_match {
            session.phase = SessionPhase::Ready;
            let stopped = terminate_session(&mut session, true).await.is_ok();
            if stopped {
                session.phase = SessionPhase::Stopped;
            } else {
                session.phase = SessionPhase::Unknown;
            }
            self.session = Some(session);
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex effective model, provider, cwd, approval policy, or reasoning effort did not match the frozen profile",
            ));
        }
        session.phase = SessionPhase::Ready;
        let mut result = json!({
            "agent_id": params.agent_id,
            "generation": params.generation,
            "command_id": params.command_id,
            "state": "ready",
            "native_scope": session.native_scope.clone(),
            "native_ref": readback.thread.id,
            "requested": {
                "model": plan.requested_model.clone(),
                "effort": selected_effort,
                "cwd": plan.workspace.to_string_lossy(),
                "permissions": plan.permissions.clone(),
                "approval_policy": plan.approval_policy.clone(),
                "mcp_policy": plan.mcp_policy.as_str(),
                "mcp_allow": plan.mcp_allow.clone(),
            },
            "effective": effective,
        });
        if let Some(mode) = session.collaboration_mode {
            result["requested"]["collaboration_mode"] = json!(mode);
        }
        session.restart = Some(Box::new(AgentRestart { params, plan }));
        self.session = Some(session);
        Ok(result)
    }

    /// Settle a pre-effect start failure after `discard_failed_start`.
    /// `session` is the owned post-discard session (phase Stopped or Unknown).
    /// Unconfirmed cleanup retains the controller with unknown; confirmed
    /// cleanup returns the authoritative failed-start value for exact replay
    /// (a residual unclassified pre-dispatch read failure becomes
    /// native_readback: no thread/resume/input was dispatched, but it is not a
    /// model refusal).
    fn settle_pre_dispatch_outcome(
        &mut self,
        session: AgentSession,
        params: &AgentStartParams,
        error: Error,
        unconfirmed_context: &str,
    ) -> Result<Value> {
        if session.phase == SessionPhase::Unknown {
            let error = unconfirmed_start_cleanup_error(error, unconfirmed_context);
            self.session = Some(session);
            return Err(error);
        }
        let error = if error.code == ErrorCode::Unknown {
            let message = format!(
                "Codex pre-dispatch metadata read failed before thread dispatch: {}",
                error.message
            );
            pre_dispatch_read_error(error, ErrorCode::NativeReadback, &message)
        } else {
            error
        };
        let error = eliot_plugin::session::classify_start_failure(error, "codex", "prepare");
        let value = eliot_plugin::session::failed_start_value(params, error);
        self.failed_start = Some(FailedStart);
        Ok(value)
    }

    async fn initialize_native(
        client: &NativeClient,
        workspace: &Path,
        requested_model: Option<&str>,
        daemon_model: Option<&str>,
        requested_effort: Option<&str>,
        experimental_api: bool,
        context: NativeStartContext<'_>,
    ) -> Result<(SelectedModel, String, PathBuf)> {
        let init_params = NativeInitializeParams {
            client_info: NativeClientInfo {
                name: "eliot".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
                title: Some("Eliot".to_owned()),
            },
            capabilities: (experimental_api
                || context.cyber_access_program.is_some()
                || context.route.requires_chatgpt())
            .then_some(NativeInitializeCapabilities {
                experimental_api: true,
            }),
        };
        let init_value = serde_json::to_value(init_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex initialize params could not be encoded",
            )
        })?;
        let initialized: NativeInitializeResponse = serde_json::from_value(
            client
                .call("initialize", init_value, Instant::now() + RPC_TIMEOUT)
                .await
                .map_err(|error| {
                    // Only prerequisite reads ran; no thread or input was dispatched.
                    pre_dispatch_read_error(
                        error,
                        ErrorCode::ProfileError,
                        "Codex app-server initialize failed",
                    )
                })?,
        )
        .map_err(|_| {
            Error::new(
                ErrorCode::ProfileError,
                "Codex app-server initialize response was invalid",
            )
        })?;
        if initialized.codex_home.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex app-server did not identify its data scope",
            ));
        }
        if initialized.platform_family.trim().is_empty()
            || initialized.platform_os.trim().is_empty()
            || initialized.user_agent.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex app-server initialize omitted runtime identity fields",
            ));
        }
        client
            .notify("initialized", None, Instant::now() + RPC_TIMEOUT)
            .await
            .map_err(|error| {
                // Only prerequisite reads ran; no thread or input was dispatched.
                pre_dispatch_read_error(
                    error,
                    ErrorCode::ProfileError,
                    "Codex app-server did not accept initialized",
                )
            })?;

        crate::discovery::verify_initialized_store(
            client,
            &initialized,
            context.store,
            workspace,
            context.metadata_secrets,
            Instant::now() + RPC_TIMEOUT,
        )
        .await
        .map_err(|error| {
            // Only prerequisite reads ran; no thread or input was dispatched.
            if error.code == ErrorCode::Unknown {
                pre_dispatch_read_error(
                    error,
                    ErrorCode::NativeScopeUnverified,
                    "Codex native store selection could not be verified",
                )
            } else {
                error
            }
        })?;
        let native_scope = context.store.native_scope.clone();
        let codex_home = PathBuf::from(&initialized.codex_home);

        let catalogue_changed = context
            .route
            .verify_effective_config(
                client,
                workspace,
                context.metadata_secrets,
                context.catalogue_digest,
                context.resuming,
                Instant::now() + RPC_TIMEOUT,
            )
            .await?;

        // Requested vs observed MCP surface is read after thread dispatch
        // (see `read_mcp_status`): the installed `mcpServerStatus/list`
        // reports per-thread runtime state, and without a loaded thread
        // every entry's status is unavailable, so a pre-thread read cannot
        // prove anything about the isolated surface. Inherit performs no
        // inventory readback at all and reports the set as unknown instead
        // of echoing the requested set.
        if !context.route.requires_chatgpt() {
            let requested = requested_model.ok_or_else(|| {
                Error::new(
                    ErrorCode::ProfileError,
                    "Codex Responses route requires an explicit model id",
                )
            })?;
            let catalogue_omits_model =
                if catalogue_changed || context.cyber_access_program.is_some() {
                    let entries = discover_models(client).await;
                    if let Some(program) = context.cyber_access_program {
                        require_cyber_access_program(
                            entries.as_ref().map_err(Clone::clone)?,
                            Some(requested),
                            program,
                        )?;
                    }
                    let entry = entries
                        .as_deref()
                        .ok()
                        .and_then(|entries| entries.iter().find(|entry| entry.id == requested));
                    if let Some(effort) = requested_effort {
                        verify_catalogue_effort(entry, effort, true)?;
                    }
                    entries.is_ok() && entry.is_none()
                } else {
                    false
                };
            return Ok((
                SelectedModel {
                    id: requested.to_owned(),
                    effort: context.route.optional_effort(requested_effort)?,
                    catalogue_omits_model,
                },
                native_scope,
                codex_home,
            ));
        }

        let entries = discover_models(client).await?;
        let frozen = daemon_model.filter(|id| !id.trim().is_empty());
        if catalogue_changed && requested_model.or(frozen).is_none() {
            return Err(Error::new(
                ErrorCode::ResumeModelUnbound,
                "Codex catalogue changed and the retained Agent has no exact model selector. Switch the Agent to an explicit model to continue from its worktree.",
            ));
        }
        let selection = if let Some(id) = requested_model.or(frozen) {
            ModelSelection::new(
                id,
                entries.iter().find(|entry| {
                    entry.id == id
                        && requested_model.is_none_or(|requested| entry.model == requested)
                }),
            )
        } else {
            let default = entries
                .iter()
                .find(|entry| entry.is_default)
                .ok_or_else(|| {
                    eliot_plugin::start_classification::harness_unavailable_model(
                        "codex",
                        "model_list",
                        "Codex model/list reported no default model; use an explicit model",
                    )
                })?;
            ModelSelection::new(&default.id, Some(default))
        };
        if let Some(program) = context.cyber_access_program {
            require_cyber_access_program(&entries, Some(selection.id), program)?;
        }
        // An unchanged catalogue may omit an explicit profile selector as an
        // advisory. A daemon-selected default needs a row to verify its effort.
        let advisory_omission =
            !catalogue_changed && requested_model.is_some() && selection.catalogue_omits_model();
        if let Some(effort) = requested_effort
            && !advisory_omission
        {
            verify_catalogue_effort(selection.catalogue_entry, effort, catalogue_changed)?;
        }
        Ok((
            SelectedModel {
                id: selection.id.to_owned(),
                effort: requested_effort.map(str::to_owned),
                catalogue_omits_model: selection.catalogue_omits_model(),
            },
            native_scope,
            codex_home,
        ))
    }

    /// Read the native MCP inventory for requested-vs-observed reporting,
    /// scoped to the owned thread. The installed `mcpServerStatus/list`
    /// reports per-thread runtime state (null/unavailable without a loaded
    /// thread per the 0.167.1 schema), so only a thread-scoped read can
    /// prove which servers are actually present and enabled; callers run
    /// this after thread/start|resume and before any input. Names only:
    /// tool/resource payloads are never retained. A page that echoes a
    /// known credential fails the read; truncation of the page loop leaves
    /// the inventory incomplete. The inventory itself is a read, so a failed
    /// read stays deterministic: no input was dispatched and the caller
    /// settles the empty thread without replaying an uncertain effect.
    async fn read_mcp_status(
        client: &NativeClient,
        thread_id: &str,
        allow: Option<&[String]>,
        own_mcp_server: Option<&str>,
        required_own_tools: &[&str],
        metadata_secrets: &[String],
        deadline: Option<Instant>,
    ) -> Result<McpReadback> {
        let mut accumulated: Vec<String> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut cursor: Option<String> = None;
        let mut incomplete = true;
        let mut own_tools_ready = required_own_tools.is_empty();
        let mut own_tools_starting = false;
        for _ in 0..crate::mcp::MAX_MCP_STATUS_PAGES {
            let mut params = json!({
                "detail": "toolsAndAuthOnly",
                "limit": 100,
                "threadId": thread_id,
            });
            if let Some(cursor) = cursor.as_deref() {
                params["cursor"] = Value::String(cursor.to_owned());
            }
            let response = client
                .call(
                    "mcpServerStatus/list",
                    params,
                    deadline.unwrap_or_else(|| Instant::now() + RPC_TIMEOUT),
                )
                .await
                .map_err(|error| {
                    // The inventory is a read: no input was dispatched, so a
                    // failed read stays deterministic.
                    pre_dispatch_read_error(
                        error,
                        ErrorCode::NativeReadback,
                        "Codex mcpServerStatus/list read failed; no input was sent",
                    )
                })?;
            let page = parse_status_page(
                &response,
                allow.unwrap_or_default(),
                own_mcp_server.unwrap_or_default(),
            )?;
            if !own_tools_ready && let Some(entries) = response["data"].as_array() {
                for entry in entries
                    .iter()
                    .filter(|entry| entry["name"].as_str() == own_mcp_server)
                {
                    match entry["runtimeStatus"].as_str() {
                        Some("notStarted" | "starting") => own_tools_starting = true,
                        Some("connected") if entry["toolsError"].is_null() => {
                            own_tools_ready |= entry["tools"].as_object().is_some_and(|tools| {
                                required_own_tools
                                    .iter()
                                    .all(|tool| tools.contains_key(*tool))
                            });
                        }
                        _ => {}
                    }
                }
            }
            let names = Value::Array(page.effective.iter().cloned().map(Value::String).collect());
            if SecretPolicy::new(metadata_secrets.iter().cloned()).contains_value(&names) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "Codex MCP inventory contains a known secret",
                ));
            }
            cursor = merge_status_page(&mut accumulated, &mut seen, page, allow.is_some())?;
            if cursor.is_none() {
                incomplete = false;
                break;
            }
        }
        if incomplete {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex MCP inventory is paginated beyond its bound",
            ));
        }
        if !own_tools_ready {
            if own_tools_starting {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "Codex managed reporting tools are still starting",
                ));
            }
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex did not connect the managed Swarm MCP server with its reporting tools",
            ));
        }
        // The thread-scoped inventory must show Eliot's own server enabled.
        if let Some(server) = own_mcp_server {
            require_minimal_own_server(&accumulated, server)?;
        } else if !accumulated.is_empty() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex provider probe must have an empty MCP inventory",
            ));
        }
        Ok(McpReadback::verified(accumulated))
    }

    async fn command(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        if self.observer.is_some() || self.failed_attach.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "an observer cannot issue native control commands",
            ));
        }
        let params: AgentCommandParams = decode(raw, "Codex agent.command params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        if !matches!(params.verb, AgentCommandVerb::Interrupt)
            && let Some(session) = &self.session
            && let Some(deadlines) = &session.deadlines
            && *deadlines.dispatch_closed.borrow()
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex Agent Runtime deadline closed dispatch",
            ));
        }
        match &params.verb {
            AgentCommandVerb::Send => self.send_command(params, peer).await,
            AgentCommandVerb::Compact => self.compact_command(params).await,
            AgentCommandVerb::Steer => self.steer(params).await,
            AgentCommandVerb::Inject => self.inject_active_turn(params).await,
            AgentCommandVerb::Interrupt => self.interrupt(params).await,
            AgentCommandVerb::Approve | AgentCommandVerb::Deny | AgentCommandVerb::Answer => {
                self.reply_request(params).await
            }
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Codex plugin command verb is not implemented",
            )),
        }
    }

    async fn compact_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let Some(session) = self.session.as_mut() else {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex Agent session has not started",
            ));
        };
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if params.turn_id.is_some() || params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "compact requires an idle generation and takes no turn or request binding",
            ));
        }
        let command_id = params.command_id.clone();
        let event_status = session.events.status();
        // current_turn retains the last accepted input for teardown. The
        // committed event state and native thread readback prove quiescence.
        if session.phase != SessionPhase::Ready
            || !event_status.ready
            || event_status.active_turn_id.is_some()
            || event_status.source_unknown
            || event_status.batch_unknown
        {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": "Codex compact requires a ready idle session",
            }));
        }
        let Some(thread_id) = session
            .thread_id
            .as_deref()
            .filter(|thread_id| event_status.thread_id.as_deref() == Some(*thread_id))
            .map(str::to_owned)
        else {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": "Codex compact has no exact owned thread",
            }));
        };
        let thread = match read_owned_thread(&session.native_client, &thread_id).await {
            Ok(thread) => thread,
            Err(_) => {
                return Ok(json!({
                    "state": "rejected",
                    "command_id": command_id,
                    "reason": "Codex thread/read did not prove an idle owned thread",
                }));
            }
        };
        if thread_state(&thread) != "idle" {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": "Codex native thread is not idle",
            }));
        }
        let previous_turn =
            match read_latest_native_turn_status(&session.native_client, &thread_id).await {
                Ok(turn) => turn,
                Err(_) => {
                    return Ok(json!({
                        "state": "rejected",
                        "command_id": command_id,
                        "reason": "Codex newest native turn readback is unavailable",
                    }));
                }
            };
        if previous_turn.as_ref().is_some_and(|(_, status)| {
            !matches!(status.as_str(), "completed" | "failed" | "interrupted")
        }) {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": "Codex newest native turn is not terminal",
            }));
        }
        if let Err(error) = session
            .events
            .begin_compaction(command_id.clone(), previous_turn.map(|(turn, _)| turn))
            .await
        {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": error.code,
            }));
        }
        let compact_params = NativeThreadCompactStartParams {
            thread_id: thread_id.clone(),
        };
        use CompactionFailureStage::{Lifecycle, NativeEvent, NativeReply, Readback};
        let secrets = SecretPolicy::new(session.secrets.iter().cloned());
        let incomplete = |state, receipt_id, stage, message: &str| {
            let message = secrets
                .redact_text(message)
                .trim()
                .chars()
                .take(768)
                .collect();
            let mut value = json!({
                "state": state,
                "command_id": command_id,
                "compaction": {"completed": false},
                "compaction_failure": CompactionFailure { stage, message },
            });
            if let Some(receipt_id) = receipt_id {
                value["compaction"]["receipt_id"] = json!(receipt_id);
            }
            value
        };
        let response = match session
            .native_client
            .call(
                "thread/compact/start",
                serde_json::to_value(compact_params).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Codex compact params could not be encoded",
                    )
                })?,
                Instant::now() + RPC_TIMEOUT,
            )
            .await
        {
            Ok(response) => response,
            Err(error)
                if error.code == ErrorCode::NativeRejected
                    && crate::native::types::history_missing_tool_output(&error.message) =>
            {
                session.phase = SessionPhase::Unknown;
                return Ok(json!({
                    "state": "rejected",
                    "command_id": command_id,
                    "reason": "Codex rejected compaction because its native tool history is incomplete",
                    "compaction": {"completed": false},
                    "native_session_failure": eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT,
                }));
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "native_not_dispatched" | "native_rejected" | "frame_too_large" | "busy"
                ) =>
            {
                if session
                    .events
                    .clear_compaction(command_id.clone())
                    .await
                    .is_err()
                {
                    session.phase = SessionPhase::Unknown;
                    let stage = if error.code == ErrorCode::NativeRejected {
                        NativeReply
                    } else {
                        Lifecycle
                    };
                    return Ok(incomplete("unknown", None, stage, &error.message));
                }
                return Ok(json!({
                    "state": "rejected",
                    "command_id": command_id,
                    "reason": "Codex rejected native compaction before acceptance",
                }));
            }
            Err(error) => {
                session.phase = SessionPhase::Unknown;
                return Ok(incomplete("unknown", None, Lifecycle, &error.message));
            }
        };
        if serde_json::from_value::<NativeThreadCompactStartResponse>(response).is_err() {
            session.phase = SessionPhase::Unknown;
            return Ok(incomplete(
                "unknown",
                None,
                Lifecycle,
                "Codex compact/start reply did not match its native schema",
            ));
        }
        if let Err(error) = session.events.accept_compaction(command_id.clone()).await {
            session.phase = SessionPhase::Unknown;
            return Ok(incomplete("unknown", None, Lifecycle, &error.message));
        }
        let progress = match session
            .events
            .wait_compaction(&command_id, Instant::now() + COMPACTION_TIMEOUT)
            .await
        {
            Ok(progress) => progress,
            Err(error) => {
                session.phase = SessionPhase::Unknown;
                let status = session.events.status();
                let progress = status
                    .compaction
                    .as_ref()
                    .filter(|progress| progress.command_id == command_id);
                let (stage, message) = progress
                    .and_then(|progress| progress.native_error_for(&command_id))
                    .map_or((Lifecycle, error.message.as_str()), |error| {
                        (NativeEvent, error)
                    });
                let mut outcome = incomplete("unknown", None, stage, message);
                if progress.is_some_and(|progress| progress.history_missing_tool_output) {
                    outcome["native_session_failure"] =
                        json!(eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT);
                }
                return Ok(outcome);
            }
        };
        if progress.history_missing_tool_output
            && progress.terminal_status.as_deref() != Some("completed")
        {
            session.phase = SessionPhase::Unknown;
            let state = if progress.terminal_status.as_deref() == Some("failed") {
                "failed"
            } else {
                "unknown"
            };
            let reason = "Codex reported incomplete native tool history during compaction";
            let mut outcome = incomplete(
                state,
                progress.turn_id.as_deref(),
                NativeEvent,
                progress.native_error_for(&command_id).unwrap_or(reason),
            );
            outcome["reason"] = json!(reason);
            outcome["native_session_failure"] =
                json!(eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT);
            return Ok(outcome);
        }
        let Some(turn_id) = progress.turn_id.as_deref() else {
            session.phase = SessionPhase::Unknown;
            return Ok(incomplete(
                "unknown",
                None,
                Lifecycle,
                "Codex compaction did not report a native turn ID",
            ));
        };
        let incomplete_turn = |state, message: &str| {
            let (stage, message) = progress
                .native_error_for(&command_id)
                .map_or((Lifecycle, message), |error| (NativeEvent, error));
            incomplete(state, Some(turn_id), stage, message)
        };
        match progress.terminal_status.as_deref() {
            Some(status @ ("failed" | "interrupted")) => Ok(incomplete_turn(
                "failed",
                &format!("Codex reported native compaction {status}"),
            )),
            Some("completed")
                if progress.item_started
                    && progress.item_completed
                    && progress
                        .item_id
                        .as_deref()
                        .is_some_and(|id| !id.trim().is_empty()) =>
            {
                let thread = match read_owned_thread(&session.native_client, &thread_id).await {
                    Ok(thread) => thread,
                    Err(error) => {
                        session.phase = SessionPhase::Unknown;
                        return Ok(incomplete(
                            "unknown",
                            Some(turn_id),
                            Readback,
                            &error.message,
                        ));
                    }
                };
                let latest = match read_latest_native_turn_status(
                    &session.native_client,
                    &thread_id,
                )
                .await
                {
                    Ok(latest) => latest,
                    Err(error) => {
                        session.phase = SessionPhase::Unknown;
                        return Ok(incomplete(
                            "unknown",
                            Some(turn_id),
                            Readback,
                            &error.message,
                        ));
                    }
                };
                if thread_state(&thread) == "idle"
                    && latest.as_ref().is_some_and(|(latest_id, status)| {
                        latest_id == turn_id && status == "completed"
                    })
                {
                    Ok(json!({
                        "state": "applied",
                        "command_id": command_id,
                        "compaction": {"completed": true, "receipt_id": turn_id},
                    }))
                } else {
                    session.phase = SessionPhase::Unknown;
                    Ok(incomplete(
                        "unknown",
                        Some(turn_id),
                        Readback,
                        "Codex readback did not confirm a completed compaction on the owned idle thread",
                    ))
                }
            }
            _ => {
                session.phase = SessionPhase::Unknown;
                Ok(incomplete_turn(
                    "unknown",
                    "Codex did not report a complete native compaction lifecycle",
                ))
            }
        }
    }
    /// Build one native `turn/start` request from the effective model and
    /// effort. Omitted effort omits the wire field (schema: effort
    /// optional, anyOf ReasoningEffort|null), preserving the native
    /// default. Native replaces the full collaboration settings when the
    /// mode is present, so a null effort there would clear the
    /// native-configured selection: carry the actual native readback
    /// instead; no arbitrary reasoning is forced, the requested effort
    /// stays absent and the normal turn `effort` field above stays omitted.
    fn turn_start_params(
        thread_id: String,
        input: Vec<NativeUserInput>,
        model: String,
        effort: Option<String>,
        collaboration_mode: Option<NativeCollaborationModeKind>,
        native_effort: Option<String>,
        cyber_access_program: Option<CyberAccessProgram>,
    ) -> NativeTurnStartParams {
        NativeTurnStartParams {
            thread_id,
            input,
            cwd: None,
            model: Some(model.clone()),
            effort: effort.clone(),
            collaboration_mode: collaboration_mode.map(|mode| NativeCollaborationMode {
                mode,
                settings: NativeCollaborationSettings {
                    model,
                    reasoning_effort: effort.or(native_effort),
                    developer_instructions: None,
                },
            }),
            sandbox_policy: None,
            client_user_message_id: None,
            cyber_access_program,
        }
    }

    async fn send_event_status(session: &AgentSession) -> Result<events::EventStatus> {
        let published = session.events.status();
        if published.failure.is_some() || published.active_turn_id.is_none() {
            return Ok(published);
        }
        let until = Instant::now() + Duration::from_secs(5);
        // Store can release a send as soon as it commits the terminal event.
        // Ask the event actor after that commit, before trusting its snapshot.
        let status = session.events.current_status(until).await?;
        let Some((thread_id, turn_id)) = session
            .thread_id
            .as_deref()
            .zip(status.active_turn_id.as_deref())
            .filter(|_| status.failure.is_none())
        else {
            return Ok(status);
        };
        if !session
            .current_turn
            .as_ref()
            .is_some_and(|(command, turn)| {
                turn == turn_id && status.active_command_id.as_deref() == Some(command.as_str())
            })
        {
            return Ok(status);
        }
        let Some(turn) = find_owned_turn(&session.native_client, thread_id, turn_id, until).await?
        else {
            return Ok(status);
        };
        if !matches!(
            turn["status"].as_str(),
            Some("completed" | "interrupted" | "failed")
        ) {
            return Ok(status);
        }
        let final_text = timeout_at(
            until,
            read_final_text(&session.native_client, thread_id, turn_id, &session.secrets),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex terminal readback timed out",
            )
        })??;
        session
            .events
            .settle_readback(thread_id.to_owned(), turn, final_text, until)
            .await?;
        session.events.current_status(until).await
    }

    async fn restart_agent(session: &mut AgentSession, peer: &PeerClient) -> Result<()> {
        if session.principal.is_none() {
            return Err(account_unavailable_error());
        }
        let restart = session.restart.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex Agent has no retained launch plan",
            )
        })?;
        let plan = &restart.plan;
        let params = &restart.params;
        let thread_id = session.thread_id.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex Agent has no exact thread to resume",
            )
        })?;
        let client = &session.native_client;
        let latest = read_latest_native_turn_status(client, thread_id).await?;
        let retained_turn = latest.as_ref().map(|(id, _)| id.as_str());
        verify_resume_preflight(client, thread_id, retained_turn, false).await?;
        let mut replacement = NativeProcess::spawn_backpressured(
            command_launch(session.launch.clone())?,
            SecretPolicy::new(session.secrets.iter().cloned()),
        )
        .await?;
        let client = replacement.client();
        let (selected, scope, _) = Self::initialize_native(
            &client,
            &plan.workspace,
            Some(&session.selected_model),
            plan.daemon_model.as_deref(),
            session.selected_effort.as_deref(),
            plan.collaboration_mode.is_some(),
            NativeStartContext {
                route: &plan.route,
                store: &plan.frozen_store,
                catalogue_digest: plan.catalogue_digest.as_deref(),
                metadata_secrets: &plan.metadata_secrets,
                resuming: true,
                cyber_access_program: plan.cyber_access_program,
            },
        )
        .await?;
        prove_replacement_principal(&mut replacement, &plan.route, session.principal.as_ref())
            .await?;
        if scope != session.native_scope {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "Codex replacement is outside the retained native scope",
            ));
        }
        let retire = session.events.begin_restart(client.clone()).await?;
        session.phase = SessionPhase::Unknown;
        retire.send_replace(true);
        let until = Instant::now() + RPC_TIMEOUT;
        session
            .native
            .transport
            .close_gracefully(until, true)
            .await?;
        session.native.await_output_drained(until).await?;
        session.events.drain_native().await?;

        session.native = replacement;
        session
            .events
            .replace_transport(
                client.clone(),
                session.native.take_frames()?,
                session.native.stream_state(),
            )
            .await?;
        register_native_process(
            peer,
            &plan.credential,
            &session.agent_id,
            session.generation,
            session.native.pid(),
            "Codex",
            "app-server",
            "thread",
            RPC_TIMEOUT,
        )
        .await?;
        #[cfg(windows)]
        if plan.sandbox_mode == NativeSandboxMode::WorkspaceWrite {
            verify_windows_sandbox_ready(&client).await?;
        }
        verify_resume_preflight(&client, thread_id, retained_turn, false).await?;
        let config = NativeThreadConfigOverrides::from_profile(
            selected.effort.clone(),
            plan.native_subagents.as_deref(),
            params.pass_agent_identity_to_shell.unwrap_or(true),
            &params.commit_roots,
        );
        let response = client
            .call(
                "thread/resume",
                agent_resume_params(plan, params, &selected.id, thread_id, config)?,
                Instant::now() + RPC_TIMEOUT,
            )
            .await?;
        let idle = response
            .get("thread")
            .is_some_and(|thread| thread_state(thread) == "idle");
        let readback: ThreadStartReadback =
            decode(&response, "Codex replacement omitted thread readback")?;
        if !idle
            || readback.thread.id != thread_id
            || !agent_settings_match(plan, &readback, &selected.id, selected.effort.as_deref())
            || !sandbox_matches(
                &readback.sandbox,
                &plan.permissions,
                &plan.workspace,
                &params.commit_roots,
            )
        {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex replacement did not prove the exact idle thread and retained settings",
            ));
        }
        if !plan.provider_probe {
            deliver_swarm_skill(&client, &plan.data_dir).await?;
        }
        if plan.mcp_policy == McpPolicy::Minimal {
            Self::read_mcp_status(
                &client,
                thread_id,
                Some(&plan.mcp_allow),
                (!plan.provider_probe).then_some(plan.mcp_server_name.as_str()),
                &[],
                &plan.metadata_secrets,
                None,
            )
            .await?;
        }
        session.native_client = client;
        session.native_effort = readback.reasoning_effort;
        session.phase = SessionPhase::Ready;
        Ok(())
    }

    async fn send_command(
        &mut self,
        params: AgentCommandParams,
        peer: &PeerClient,
    ) -> Result<Value> {
        let request_received = Instant::now();
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::BadState, "Codex Agent session has not started")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if session.phase != SessionPhase::Ready {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex session or event source outcome is unresolved",
            ));
        }
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Codex send requires args.text"))?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Codex input exceeds 512 KiB",
            ));
        }
        let event_status = Self::send_event_status(session).await.map_err(|error| {
            contextual_error(
                error,
                ErrorCode::NativeNotDispatched,
                format!(
                    "Codex could not reconcile the previous turn. Run swarm interrupt {} before sending again.",
                    session.agent_id
                ),
            )
            .with_where("plugin.codex.command.send")
        })?;
        if let Some(reason) = event_status.failure {
            return Err(Error::new(ErrorCode::NativeNotDispatched, reason)
                .with_where(crate::capabilities::SEND_SOURCE_GATE_LOCATION)
                .with_origin(
                    eliot_core::FailureOrigin::Swarm,
                    crate::capabilities::SEND_SOURCE_GATE_EVIDENCE,
                ));
        }
        if event_status.pending_late_item_readbacks != 0 {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex is verifying the turn binding of a late item",
            )
            .with_where("plugin.codex.command.send")
            .with_origin(
                eliot_core::FailureOrigin::Swarm,
                "send gate refused: late-item turn binding is pending",
            ));
        }
        if event_status.active_turn_id.is_some() {
            return Err(
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!(
                        "Codex still has an unresolved active turn. Run swarm interrupt {} before sending again.",
                        session.agent_id
                    ),
                )
                    .with_where("plugin.codex.command.send")
                    .with_origin(
                        eliot_core::FailureOrigin::Swarm,
                        "send gate refused: native turn already active",
                    ),
            );
        }
        let combined = with_claimed_context(text, &params.context, "Codex")?;
        let restarted = event_status.network_permission_revoked;
        if restarted {
            let restart_by = request_received + AGENT_RESTART_BUDGET;
            match timeout_at(restart_by, Self::restart_agent(session, peer)).await {
                Ok(result) => {
                    result.map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?
                }
                Err(_) => {
                    // restart_agent marks the session unknown when it starts
                    // retiring the old transport. A timeout in preparation
                    // leaves that transport available for another SEND.
                    return Err(restart_deadline_error());
                }
            }
        }
        let command_id = params.command_id.clone();
        // A retained `configure` overlay rides the per-turn fields the
        // installed schema accepts; without one the frozen session values
        // apply unchanged.
        let model = params
            .model_override
            .clone()
            .unwrap_or_else(|| session.selected_model.clone());
        if let Some(program) = session.cyber_access_program
            && model != session.selected_model
        {
            let entries = discover_models(&session.native_client)
                .await
                .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
            require_cyber_access_program(&entries, Some(&model), program)
                .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        }
        let effort = params
            .effort_override
            .clone()
            .or_else(|| session.selected_effort.clone());
        // What the native turn request actually carries: the requested
        // override, or the native readback when the profile (and the
        // overlay) left effort absent. Reported through the turn association
        // only under a `configure` overlay; plain sends keep their exact
        // event shape.
        let sent_model = params.config_revision.is_some().then(|| model.clone());
        let sent_effort = params
            .config_revision
            .is_some()
            .then(|| effort.clone().or_else(|| session.native_effort.clone()))
            .flatten();
        let thread_id = session
            .thread_id
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::Unknown, "Codex thread identity is unresolved"))?;
        let turn_params = Self::turn_start_params(
            thread_id.clone(),
            vec![NativeUserInput::Text(NativeTextUserInput::text(combined))],
            model.clone(),
            effort.clone(),
            session.collaboration_mode,
            session.native_effort.clone(),
            session.cyber_access_program,
        );
        let encoded = serde_json::to_value(turn_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex turn/start params could not be encoded",
            )
        })?;
        let request_started_at = Instant::now();
        let deadline = if restarted {
            request_received + AGENT_RESTART_SEND_BUDGET
        } else {
            request_started_at + RPC_TIMEOUT
        };
        if request_started_at >= deadline {
            return Err(restart_deadline_error());
        }
        if let Some(deadlines) = &session.deadlines {
            deadlines.begin_turn(&command_id)?;
        }
        let response = session
            .native_client
            .call("turn/start", encoded, deadline)
            .await;
        if let Err(error) = &response
            && (native_no_write(error.code.as_str())
                || matches!(
                    error.code,
                    ErrorCode::NativeRejected | ErrorCode::FrameTooLarge
                ))
            && let Some(deadlines) = &session.deadlines
        {
            deadlines.refuse_turn(&command_id);
        }
        let response = match response {
            Ok(value) => value,
            Err(error) if native_no_write(error.code.as_str()) => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Codex turn/start was not dispatched",
                }));
            }
            Err(error) if error.code == ErrorCode::NativeRejected => {
                if crate::native::types::history_missing_tool_output(&error.message) {
                    session.phase = SessionPhase::Unknown;
                    return Ok(json!({
                        "state": "rejected",
                        "reason": "Codex rejected turn/start because its native tool history is incomplete",
                        "native_session_failure": eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT,
                    }));
                }
                return Ok(json!({"state": "rejected", "reason": "Codex rejected turn/start"}));
            }
            Err(error) if error.code == ErrorCode::FrameTooLarge => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Codex turn/start frame exceeded the native transport bound before dispatch",
                }));
            }
            Err(_) => {
                return unknown_send_result(
                    session,
                    request_started_at,
                    "Codex turn/start may have applied; the input will not be repeated",
                );
            }
        };
        let started: NativeTurnStartResponse =
            match serde_json::from_value::<NativeTurnStartResponse>(response) {
                Ok(started) if !started.turn.id.trim().is_empty() => started,
                _ => {
                    return unknown_send_result(
                        session,
                        request_started_at,
                        "Codex turn/start returned no exact turn identity",
                    );
                }
            };
        let turn_id = started.turn.id;
        if let Some(deadlines) = &session.deadlines {
            deadlines.bind_turn(&command_id, &turn_id);
        }
        session.current_turn = Some((command_id.clone(), turn_id.clone()));
        if session
            .events
            .associate_turn(
                command_id.clone(),
                turn_id.clone(),
                params.context.clone(),
                sent_model.clone(),
                sent_effort.clone(),
            )
            .await
            .is_err()
        {
            session.phase = SessionPhase::Unknown;
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex turn was accepted but turn.started was not acknowledged",
            ));
        }
        // Echo what the native request carried when a `configure` overlay
        // applied, so the settled outcome reads back the effective values
        // alongside the native turn association. Unchanged without one.
        let mut result = json!({"state": "applied", "turn_id": turn_id});
        if let Some(revision) = params.config_revision {
            result["config_revision"] = json!(revision);
            result["model"] = json!(model);
            result["effort"] = json!(sent_effort);
        }
        Ok(result)
    }

    async fn steer(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::BadState, "Codex Agent session has not started")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "turn/steer does not accept request_id",
            ));
        }
        let turn_id = params
            .turn_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleTurn,
                    "turn/steer requires a captured turn id",
                )
            })?;
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Codex steer requires args.text"))?;
        if params.verb != AgentCommandVerb::Inject && text.len() > MAX_TEXT_BYTES {
            return Ok(rejected_control("Codex steer input exceeds 512 KiB"));
        }
        if session.secrets.iter().any(|secret| text.contains(secret)) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Codex steer contains a known credential",
            ));
        }
        if session.phase != SessionPhase::Ready
            || session.events.status().active_turn_id.as_deref() != Some(turn_id)
        {
            let result = rejected_control("Codex steer does not match a healthy active turn");
            return Ok(result);
        }
        let Some(thread_id) = session.thread_id.clone() else {
            let result = unknown_control("Codex thread identity is unresolved");
            return Ok(result);
        };
        let turn_params = NativeTurnSteerParams {
            expected_turn_id: turn_id.to_owned(),
            input: vec![NativeUserInput::Text(NativeTextUserInput::text(
                text.to_owned(),
            ))],
            thread_id,
        };
        let encoded = serde_json::to_value(turn_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex turn/steer params could not be encoded",
            )
        })?;
        match session
            .native_client
            .call("turn/steer", encoded, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "native_not_dispatched" | "native_rejected" | "frame_too_large" | "busy"
                ) =>
            {
                let result = rejected_control("Codex turn/steer was not applied");
                Ok(result)
            }
            Err(_) => {
                let result = unknown_control("Codex turn/steer outcome is unknown");
                Ok(result)
            }
            Ok(response) => {
                let steer: NativeTurnSteerResponse =
                    match serde_json::from_value::<NativeTurnSteerResponse>(response) {
                        Ok(steer) if steer.turn_id == turn_id => steer,
                        _ => {
                            let result = unknown_control(
                                "Codex turn/steer did not confirm the captured turn id",
                            );
                            return Ok(result);
                        }
                    };
                let result = json!({
                    "state": "applied",
                    "command_id": params.command_id,
                    "turn_id": steer.turn_id,
                });
                Ok(result)
            }
        }
    }

    /// Direct `active_turn` inject: one command is one native turn/steer
    /// effect on the captured exact turn. The applied ack carries the typed
    /// context outcome; rejected/unknown results settle unchanged.
    async fn inject_active_turn(&mut self, params: AgentCommandParams) -> Result<Value> {
        let args: InjectArgs = serde_json::from_value(params.args.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "inject args are malformed"))?;
        if args.point != InjectPoint::ActiveTurn {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Codex inject point is not available on the active turn",
            ));
        }
        let consumer_id = params.command_id.clone();
        let mut result = self.steer(params).await?;
        if result.get("state").and_then(Value::as_str) == Some("applied") {
            result["context_outcome"] = serde_json::to_value(ContextOutcome {
                mechanism: "codex.turn/steer".to_owned(),
                application_point: InjectPoint::ActiveTurn,
                consumer_id,
            })
            .map_err(|_| Error::new(ErrorCode::Internal, "context outcome could not be encoded"))?;
        }
        Ok(result)
    }

    async fn interrupt(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::BadState, "Codex Agent session has not started")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "turn/interrupt does not accept request_id",
            ));
        }
        let event_status = session.events.status();
        let bound_turn = params.turn_id.as_deref().filter(|id| !id.is_empty());
        if session.phase == SessionPhase::Stopped
            || (!params.owner_control
                && (bound_turn.is_none() || event_status.active_turn_id.as_deref() != bound_turn))
        {
            return Ok(rejected_control(
                "turn/interrupt does not match the exact active native turn",
            ));
        }
        let Some(thread_id) = session.thread_id.clone() else {
            let result = unknown_control("Codex thread identity is unresolved");
            return Ok(result);
        };
        let Some(turn_id) = bound_turn else {
            return Self::interrupt_owned_native_turn(session, &thread_id, &params.command_id)
                .await;
        };
        let interrupt_params = NativeTurnInterruptParams {
            thread_id,
            turn_id: turn_id.to_owned(),
        };
        let encoded = serde_json::to_value(interrupt_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex turn/interrupt params could not be encoded",
            )
        })?;
        match session
            .native_client
            .call("turn/interrupt", encoded, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "native_not_dispatched" | "native_rejected" | "frame_too_large" | "busy"
                ) =>
            {
                let result = rejected_control(&format!(
                    "Codex turn/interrupt was not applied: {}",
                    error.message
                ));
                Ok(result)
            }
            Err(_) => {
                let result = unknown_control("Codex turn/interrupt outcome is unknown");
                Ok(result)
            }
            // The daemon owns settlement on the committed turn terminal.
            Ok(_) => Ok(json!({
                "state": "acknowledged",
                "command_id": params.command_id,
                "turn_id": params.turn_id,
            })),
        }
    }

    async fn interrupt_owned_native_turn(
        session: &AgentSession,
        thread_id: &str,
        command_id: &str,
    ) -> Result<Value> {
        // Leave time within the daemon's ten-second Owner interrupt budget
        // to deliver the reply. A timeout after the native call stays unknown.
        let until = Instant::now() + Duration::from_secs(8);
        let (thread, latest) = timeout_at(until, async {
            let thread = read_owned_thread(&session.native_client, thread_id).await?;
            let latest = if matches!(thread_state(&thread), "busy" | "waiting") {
                read_latest_native_turn_status(&session.native_client, thread_id).await?
            } else {
                None
            };
            Ok::<_, Error>((thread, latest))
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex active turn readback timed out",
            )
        })?
        .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        if thread_state(&thread) == "idle" {
            return eliot_plugin::session::idle_interrupt_result(command_id, true);
        }
        let Some((turn_id, _)) = latest.filter(|(_, status)| status == "inProgress") else {
            return Ok(rejected_control(
                "Codex could not verify an exact active turn. Use swarm stop to end the session.",
            ));
        };
        let params = serde_json::to_value(NativeTurnInterruptParams {
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.clone(),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex interrupt params could not be encoded",
            )
        })?;
        let result = session
            .native_client
            .call("turn/interrupt", params, until)
            .await;
        let terminal = find_owned_turn(&session.native_client, thread_id, &turn_id, until)
            .await
            .ok()
            .flatten()
            .is_some_and(|turn| {
                matches!(
                    turn["status"].as_str(),
                    Some("completed" | "interrupted" | "failed")
                )
            });
        if terminal {
            return Ok(json!({
                "state": "applied",
                "command_id": command_id,
                "turn_id": null,
                "native_turn_id": turn_id,
                "interrupt_confirmed": true,
            }));
        }
        if let Err(error) = result
            && native_no_write(error.code.as_str())
        {
            return Ok(rejected_control(
                "Codex refused the verified native interrupt",
            ));
        }
        Ok(unknown_control(
            "Codex could not confirm that the interrupted turn ended. Use swarm stop if it remains active.",
        ))
    }

    async fn reply_request(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::BadState, "Codex Agent session has not started")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        let (turn_id, request_id) = request_reply_ids(&params, "Codex")?;
        match session
            .events
            .reply_request(
                params.command_id.clone(),
                request_id.to_owned(),
                turn_id.to_owned(),
                params.verb.as_str().to_owned(),
                params.args.clone(),
            )
            .await
        {
            Ok(result) => Ok(result),
            Err(error) if native_no_write(error.code.as_str()) => {
                let result = rejected_control("Codex request reply was not dispatched");
                Ok(result)
            }
            Err(error) if error.code == ErrorCode::Unknown => {
                Ok(unknown_control("Codex request reply outcome is unknown"))
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "invalid" | "unsupported" | "secret_in_payload" | "stale_turn" | "not_found"
                ) =>
            {
                let result = rejected_control(&error.message);
                Ok(result)
            }
            Err(error) => Err(error),
        }
    }

    async fn snapshot(&mut self, raw: &Value) -> Result<Value> {
        if let Some(observer) = self.observer.as_mut() {
            let params: ObserverSnapshotParams =
                decode(raw, "Codex observer snapshot params are invalid")?;
            return observer
                .snapshot(&params, Instant::now() + crate::discovery::READ_TIMEOUT)
                .await;
        }
        if raw.get("observation").is_some() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "an observation snapshot requires the exact retained observer attachment",
            ));
        }
        let params: AgentSnapshotParams = decode(raw, "Codex agent.snapshot params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "Codex Agent session is not retained")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if session.stop_command_id.as_deref() == Some(params.command_id.as_str())
            && session.phase == SessionPhase::Stopped
            && params.turn_id.is_none()
        {
            let event_status = session.events.status();
            let native_ref = session
                .thread_id
                .clone()
                .or_else(|| event_status.thread_id.clone());
            return Ok(json!({
                "agent_id": params.agent_id,
                "generation": params.generation,
                "command_id": params.command_id,
                "state": "stopped",
                "native_scope": session.native_scope,
                "native_ref": native_ref,
                "active_turn": null,
                "last_turn": event_status.last_turn,
                "batch_unknown": event_status.batch_unknown,
                "source_unknown": event_status.source_unknown,
                "unbound_warnings_dropped": event_status.unbound_warnings_dropped,
                "malformed_warnings_dropped": event_status.malformed_warnings_dropped,
            }));
        }
        let event_status = session.events.status();
        // The daemon binds an explicit requested turn in Store. If the
        // association acknowledgement was lost, the adapter can still
        // translate its one current native turn for the exact command.
        let turn_id = params.turn_id.clone().or_else(|| {
            session
                .current_turn
                .as_ref()
                .filter(|(command, _)| command == &params.command_id)
                .map(|(_, turn)| turn.clone())
        });
        if turn_id.is_none()
            && session.start_command_id != params.command_id
            && session.stop_command_id.as_deref() != Some(params.command_id.as_str())
        {
            return unknown_snapshot(&params, "Codex command identity is not retained");
        }
        if session.phase == SessionPhase::Stopped {
            return unknown_snapshot(
                &params,
                "Codex native process is stopped; native readback is unavailable",
            );
        }
        let Some(thread_id) = session
            .thread_id
            .as_deref()
            .or(event_status.thread_id.as_deref())
        else {
            return unknown_snapshot(&params, "Codex thread identity was not acknowledged");
        };
        let thread = match read_owned_thread(&session.native_client, thread_id).await {
            Ok(thread) => thread,
            Err(_) => {
                return unknown_snapshot(
                    &params,
                    "Codex thread/read did not prove the exact owned thread",
                );
            }
        };
        let native_state = thread_state(&thread);
        let last_turn = if let Some(turn_id) = turn_id.as_deref() {
            match read_owned_turn(
                &session.native_client,
                thread_id,
                turn_id,
                &params.command_id,
                &session.secrets,
            )
            .await
            {
                Ok(Some(facts)) => Some(facts),
                _ => {
                    return unknown_snapshot(
                        &params,
                        "Codex readback did not prove the exact requested turn",
                    );
                }
            }
        } else {
            None
        };
        let result_known = last_turn
            .as_ref()
            .is_some_and(|turn| turn.final_text.is_some());
        // This is a fresh, read-only native proof for the exact binding. The
        // daemon may use the marker as evidence provenance; it is never a
        // settlement signal and carries no retained plugin projection.
        let turn_evidence = last_turn.as_ref().map(|turn| {
            if turn.terminal && turn.provider_response_withheld_fact.is_none() {
                "thread/read+thread/turns/list+thread/items/list"
            } else {
                "thread/read+thread/turns/list"
            }
        });
        Ok(json!({
            "agent_id": params.agent_id,
            "generation": params.generation,
            "command_id": params.command_id,
            "state": native_state,
            "native_scope": session.native_scope,
            "native_ref": thread_id,
            "active_turn": last_turn.as_ref().filter(|turn| !turn.terminal).map(|turn| turn.turn_id.clone()),
            "last_turn": last_turn,
            "batch_unknown": event_status.batch_unknown,
            "source_unknown": event_status.source_unknown,
            "unbound_warnings_dropped": event_status.unbound_warnings_dropped,
            "malformed_warnings_dropped": event_status.malformed_warnings_dropped,
            "result_known": result_known,
            "turn_evidence": turn_evidence,
        }))
    }

    async fn stop(&mut self, raw: &Value) -> Result<Value> {
        if self.observer.is_some() || self.failed_attach.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "an observer cannot stop the native subject",
            ));
        }
        let params: AgentStopParams = decode(raw, "Codex agent.stop params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "Codex Agent session is not retained")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        // Latch once before native I/O. The router owns interrupt/wait and
        // daemon force custody; this adapter only performs the graceful
        // native close and verifies the event/source drain.
        if begin_stop(
            &mut session.stop_command_id,
            session.phase == SessionPhase::Stopped,
            &params.command_id,
            "Codex",
        )? {
            return Ok(json!({"state": "applied"}));
        }
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::Unknown, "stop lost its retained native session")
        })?;
        terminate_session(session, false).await?;
        Ok(json!({"state": "applied"}))
    }

    async fn shutdown(&mut self, raw: &Value) -> Result<Value> {
        let stop = if let Some(session) = &self.task_session {
            let scope: CommandScope =
                decode(raw, "Codex Task shutdown requires the original Stop scope")?;
            scope.validate()?;
            validate_task_owner_scope(&session.start_scope, &scope)?;
            Some(scope)
        } else {
            None
        };
        self.shutdown_all(stop.as_ref(), false).await
    }

    async fn shutdown_owned(&mut self) {
        let _ = self.shutdown_all(None, true).await;
    }

    async fn shutdown_all(
        &mut self,
        stop: Option<&CommandScope>,
        best_effort: bool,
    ) -> Result<Value> {
        if let Some(observer) = self.observer.as_mut() {
            let result = observer
                .shutdown(Instant::now() + crate::discovery::READ_TIMEOUT)
                .await;
            if !best_effort {
                result?;
            }
        }
        self.observer = None;
        if let Some(mut session) = self.task_session.take() {
            if let Some(stop) = stop {
                session.settle_turn_for_shutdown(stop).await?;
            }
            let until = Instant::now() + RPC_TIMEOUT;
            let result = session.terminate_native(best_effort, until).await;
            if !best_effort {
                result.map_err(|error| {
                    Error::new(
                        error.code,
                        "Codex Task native process or output did not settle during shutdown",
                    )
                })?;
                if let Some(actor) = session.event_actor.as_mut() {
                    tokio::time::timeout_at(until, wait_task_events(Some(actor)))
                        .await
                        .map_err(|_| {
                            Error::new(ErrorCode::Unknown, "Task fact source did not drain")
                        })?
                        .map_err(|error| {
                            Error::new(error.code, "Codex Task fact source failed during shutdown")
                        })?;
                }
            }
        }
        eliot_plugin::session::shutdown_session(
            self.session.as_mut(),
            best_effort,
            async |session: &mut AgentSession| {
                if session.phase == SessionPhase::Stopped {
                    Ok(())
                } else {
                    terminate_session(session, true).await
                }
            },
            async |session: &mut AgentSession| {
                session.events.close().await;
            },
        )
        .await
    }
}

async fn terminate_session(session: &mut AgentSession, force: bool) -> Result<()> {
    let events = &session.events;
    let native = &mut session.native;
    let begin = events.begin_stop();
    let native_result = async move {
        let process_deadline = Instant::now() + RPC_TIMEOUT;
        let process_exit = if force {
            // Startup/plugin-shutdown cleanup retains its separate forceful path.
            native.terminate(true, process_deadline).await
        } else {
            // Agent stop must never escalate to a child kill; daemon Job custody
            // owns force termination after this graceful close is unresolved.
            native
                .transport
                .close_gracefully(process_deadline, true)
                .await
        };
        let drained = native
            .await_output_drained(Instant::now() + RPC_TIMEOUT)
            .await;
        (process_exit, drained)
    };
    let end = events.end_stop();
    let result =
        eliot_plugin::session::stop_owned_session("Codex", None, begin, native_result, end).await;
    session.phase = if result.is_ok() {
        SessionPhase::Stopped
    } else {
        SessionPhase::Unknown
    };
    result
}

async fn discard_unstarted(session: &mut AgentSession) {
    session.events.close().await;
    session.phase = match session
        .native
        .terminate(true, Instant::now() + RPC_TIMEOUT)
        .await
    {
        Ok(_) => SessionPhase::Stopped,
        Err(_) => SessionPhase::Unknown,
    };
}

/// Expose the daemon-materialized `eliot-swarm` skill to the owned
/// app-server process. `skills/extraRoots/set` replaces the process-level
/// extra roots used to discover standalone skills without persisting them
/// (installed 0.167.1 app-server schema; connection-wide, after
/// initialize). The plugin owns one app-server per Agent generation, so
/// the roots are effectively per-session; the checkout and the global
/// skill locations stay untouched.
async fn deliver_swarm_skill(native_client: &NativeClient, data_dir: &Path) -> Result<()> {
    let roots = skill::skill_root(data_dir).join("skills");
    let roots = roots
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "Codex skill roots path is not UTF-8"))?;
    native_client
        .call(
            "skills/extraRoots/set",
            json!({ "extraRoots": [roots] }),
            Instant::now() + RPC_TIMEOUT,
        )
        .await
        .map_err(|error| {
            Error::new(
                ErrorCode::SkillUnavailable,
                format!("Codex skill roots were not delivered: {}", error.message),
            )
        })?;
    Ok(())
}

async fn discard_failed_start(session: &mut AgentSession, error: Error) -> Error {
    discard_unstarted(session).await;
    session.native_client.diagnostic_error(error)
}

fn is_archive_refusal(error: &Error, thread_id: &str) -> bool {
    error.code == ErrorCode::NativeRejected
        && error.failure_where.as_deref() == Some("plugin.codex.native.response")
        && error.message.as_str()
            == format!(
                "session {thread_id} is archived. Run `codex unarchive {thread_id}` to unarchive it first."
            )
}

fn verify_catalogue_effort(
    entry: Option<&NativeModelEntry>,
    effort: &str,
    changed: bool,
) -> Result<()> {
    if entry.is_some_and(|entry| {
        entry
            .supported_reasoning_efforts
            .iter()
            .any(|supported| supported.reasoning_effort == effort)
    }) {
        return Ok(());
    }
    if changed {
        return Err(Error::new(
            ErrorCode::ResumeEffortUnverified,
            "The changed Codex catalogue does not verify the frozen model and reasoning effort. Switch to a profile with a supported model and effort.",
        ));
    }
    Err(Error::new(
        ErrorCode::ProfileError,
        "Codex profile effort is not supported by the exact selected model",
    ))
}

/// Bounded launch catalogue: per-page `RPC_TIMEOUT` capped by an overall
/// launch budget, so two slow pages fit their individual budgets.
const LAUNCH_CATALOGUE_BUDGET: std::time::Duration = std::time::Duration::from_secs(120);

fn profile_cyber_access_program(value: Option<&Value>) -> Result<Option<CyberAccessProgram>> {
    value
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|_| {
                local_start_plan_profile_error(
                    "Codex cyber_access_program must be standard, daybreakBlue or daybreakRed",
                )
            })
        })
        .transpose()
}

fn require_cyber_access_program(
    entries: &[NativeModelEntry],
    model: Option<&str>,
    program: CyberAccessProgram,
) -> Result<()> {
    let entry = entries
        .iter()
        .find(|entry| model.map_or(entry.is_default, |id| entry.id == id));
    if entry
        .and_then(|entry| entry.available_access_programs.as_ref())
        .is_some_and(|advertised| {
            advertised
                .cyber
                .iter()
                .any(|value| value == program.as_str())
        })
    {
        return Ok(());
    }
    let model = model.or_else(|| entry.map(|entry| entry.id.as_str()));
    Err(Error::new(
        ErrorCode::ProfileError,
        format!(
            "Codex model/list did not advertise cyber access program {program} for {}",
            model.unwrap_or("the native default model")
        ),
    ))
}

async fn discover_models(client: &NativeClient) -> Result<Vec<NativeModelEntry>> {
    // Only prerequisite reads ran; no thread or input was dispatched.
    let (entries, truncated) = crate::discovery::collect_model_pages(
        client,
        RPC_TIMEOUT,
        Instant::now() + LAUNCH_CATALOGUE_BUDGET,
        || {
            Error::new(
                ErrorCode::Internal,
                "Codex model/list params could not be encoded",
            )
        },
        |error| {
            pre_dispatch_read_error(
                error,
                ErrorCode::ProfileError,
                "Codex model/list did not return a catalogue page",
            )
        },
        || {
            Error::new(
                ErrorCode::ProfileError,
                "Codex model/list page did not match the installed schema",
            )
        },
        || {
            Error::new(
                ErrorCode::ProfileError,
                "Codex model/list returned a repeated or invalid cursor",
            )
        },
    )
    .await?;
    if truncated {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Codex model/list exceeded the bounded pagination limit",
        ));
    }
    Ok(entries)
}

pub(super) async fn read_owned_thread(client: &NativeClient, thread_id: &str) -> Result<Value> {
    let response: ThreadReadback = serde_json::from_value(
        client
            .call(
                "thread/read",
                json!({"threadId": thread_id, "includeTurns": false}),
                Instant::now() + RPC_TIMEOUT,
            )
            .await?,
    )
    .map_err(|_| {
        Error::new(
            ErrorCode::NativeReadback,
            "Codex thread/read response was invalid",
        )
    })?;
    if response.thread.get("id").and_then(Value::as_str) != Some(thread_id) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Codex thread/read returned another native thread",
        ));
    }
    Ok(response.thread)
}

pub(super) async fn find_task_detector_turn(
    client: &NativeClient,
    thread_id: &str,
    operation_id: &str,
    previous_turn_id: &str,
) -> Result<Option<String>> {
    let response = client
        .call(
            "thread/turns/list",
            json!({"threadId": thread_id, "limit": 8, "sortDirection": "desc", "itemsView": "full"}),
            Instant::now() + RPC_TIMEOUT,
        )
        .await?;
    let turns = response["data"]
        .as_array()
        .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex turn page omitted data"))?;
    let mut proven = None;
    for turn in turns {
        if turn["items"].as_array().is_some_and(|items| {
            items.iter().any(|item| {
                item["type"] == "userMessage" && item["clientId"].as_str() == Some(operation_id)
            })
        }) {
            let turn_id = turn["id"]
                .as_str()
                .filter(|id| !id.trim().is_empty() && *id != previous_turn_id)
                .filter(|_| proven.is_none())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex detector marker did not identify one new native turn",
                    )
                })?;
            proven = Some(turn_id.to_owned());
        }
    }
    Ok(proven)
}

pub(super) async fn find_owned_turn(
    client: &NativeClient,
    thread_id: &str,
    turn_id: &str,
    deadline: Instant,
) -> Result<Option<Value>> {
    let mut cursor: Option<String> = None;
    let mut seen_cursors = HashSet::new();
    for _ in 0..MAX_TURN_PAGES {
        let mut params = json!({
            "threadId": thread_id,
            "limit": TURN_PAGE_SIZE,
            "sortDirection": "desc",
            "itemsView": "notLoaded",
        });
        if let Some(cursor) = &cursor {
            params["cursor"] = Value::String(cursor.clone());
        }
        let response = client.call("thread/turns/list", params, deadline).await?;
        let data = response
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex turn page omitted data"))?;
        if let Some(turn) = data
            .iter()
            .find(|turn| turn.get("id").and_then(Value::as_str) == Some(turn_id))
        {
            return Ok(Some(turn.clone()));
        }
        match response.get("nextCursor").and_then(Value::as_str) {
            Some(next) if !next.is_empty() && seen_cursors.insert(next.to_owned()) => {
                cursor = Some(next.to_owned());
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Codex turn cursor repeated",
                ));
            }
            None => break,
        }
    }
    Ok(None)
}

async fn read_owned_turn(
    client: &NativeClient,
    thread_id: &str,
    turn_id: &str,
    command_id: &str,
    secrets: &[String],
) -> Result<Option<TurnFacts>> {
    let Some(turn) =
        find_owned_turn(client, thread_id, turn_id, Instant::now() + RPC_TIMEOUT).await?
    else {
        return Ok(None);
    };
    let status = turn.get("status").and_then(Value::as_str).ok_or_else(|| {
        Error::new(
            ErrorCode::NativeReadback,
            "Codex turn omitted native status",
        )
    })?;
    let terminal = matches!(status, "completed" | "interrupted" | "failed");
    if !terminal && status != "inProgress" {
        return Ok(None);
    }
    let turn_error = if status == "failed" {
        turn.get("error").and_then(|error| {
            serde_json::from_value::<super::native::types::NativeTurnError>(error.clone()).ok()
        })
    } else {
        None
    };
    let withheld_evidence = turn_error
        .as_ref()
        .and_then(|error| error.response_withheld_fact());
    let mut diagnostics = json!({});
    events::attach_native_error(
        &mut diagnostics,
        turn_error.as_ref(),
        &SecretPolicy::new(secrets.iter().cloned()),
    );
    let final_text = if terminal && withheld_evidence.is_none() {
        read_final_text(client, thread_id, turn_id, secrets).await?
    } else {
        None
    };
    let failed_origin = (status == "failed")
        .then(|| events::failed_turn_origin(turn_error.as_ref(), withheld_evidence.is_some()));
    Ok(Some(TurnFacts {
        command_id: command_id.to_owned(),
        turn_id: turn_id.to_owned(),
        status: Some(status.to_owned()),
        final_text,
        terminal,
        native_error: diagnostics.get("native_error").cloned(),
        origin: failed_origin.map(|(origin, _)| origin),
        origin_evidence: failed_origin.map(|(_, evidence)| evidence),
        provider_response_withheld_evidence: withheld_evidence
            .as_ref()
            .map(|_| crate::native::types::WITHHELD_LEGACY_EVIDENCE),
        provider_response_withheld_fact: withheld_evidence,
    }))
}

async fn read_final_text(
    client: &NativeClient,
    thread_id: &str,
    turn_id: &str,
    secrets: &[String],
) -> Result<Option<String>> {
    let policy = SecretPolicy::new(secrets.iter().cloned());
    let mut cursor: Option<String> = None;
    let mut seen_cursors = HashSet::new();
    let mut final_text = None;
    let mut phase_unknown_text = None;
    for _ in 0..MAX_ITEM_PAGES {
        let mut params = json!({
            "threadId": thread_id,
            "turnId": turn_id,
            "limit": ITEM_PAGE_SIZE,
            "sortDirection": "desc",
        });
        if let Some(cursor) = &cursor {
            params["cursor"] = Value::String(cursor.clone());
        }
        let response = client
            .call("thread/items/list", params, Instant::now() + RPC_TIMEOUT)
            .await?;
        let data = response
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex item page omitted data"))?;
        for entry in data {
            let item = entry.get("item").unwrap_or(entry);
            if item.get("type").and_then(Value::as_str) == Some("agentMessage") {
                let text = item.get("text").and_then(Value::as_str).ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex final message omitted its text",
                    )
                })?;
                match item.get("phase").and_then(Value::as_str) {
                    Some("final_answer") => {
                        if text.len() <= MAX_EVENT_BYTES {
                            final_text = Some(policy.redact_text(text));
                        }
                        return Ok(final_text);
                    }
                    None if phase_unknown_text.is_none() && text.len() <= MAX_EVENT_BYTES => {
                        phase_unknown_text = Some(policy.redact_text(text));
                    }
                    _ => {}
                }
            }
        }
        match response.get("nextCursor").and_then(Value::as_str) {
            Some(next) if !next.is_empty() && seen_cursors.insert(next.to_owned()) => {
                cursor = Some(next.to_owned());
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Codex item cursor repeated",
                ));
            }
            None => break,
        }
    }
    Ok(final_text.or(phase_unknown_text))
}

fn thread_state(thread: &Value) -> &'static str {
    match thread
        .get("status")
        .and_then(|status| status.get("type"))
        .and_then(Value::as_str)
    {
        Some("idle") => "idle",
        Some("active") => {
            let waiting = thread
                .get("status")
                .and_then(|status| status.get("activeFlags"))
                .and_then(Value::as_array)
                .is_some_and(|flags| {
                    flags.iter().any(|flag| {
                        matches!(
                            flag.as_str(),
                            Some("waitingOnApproval" | "waitingOnUserInput")
                        )
                    })
                });
            if waiting { "waiting" } else { "busy" }
        }
        _ => "unknown",
    }
}

#[cfg(windows)]
async fn verify_windows_sandbox_ready(client: &NativeClient) -> Result<()> {
    use crate::native::types::{
        NativeWindowsSandboxReadiness, NativeWindowsSandboxReadinessResponse,
    };

    let response = match client
        .call(
            "windowsSandbox/readiness",
            json!({}),
            Instant::now() + RPC_TIMEOUT,
        )
        .await
    {
        Ok(response) => response,
        // The thread's exact sandbox readback still gates readiness when an
        // installed Codex version does not expose this diagnostic.
        Err(error)
            if error.failure_where.as_deref()
                == Some("plugin.codex.native.response.method_not_found") =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let readiness: NativeWindowsSandboxReadinessResponse =
        decode(&response, "invalid Codex windowsSandbox/readiness response")?;
    let (status, action) = match readiness.status {
        NativeWindowsSandboxReadiness::Ready => return Ok(()),
        NativeWindowsSandboxReadiness::NotConfigured => (
            "notConfigured",
            "Configure a Windows sandbox in Codex to use workspace-write.",
        ),
        NativeWindowsSandboxReadiness::UpdateRequired => (
            "updateRequired",
            "Complete the administrator-approved Codex Windows sandbox setup to use workspace-write.",
        ),
    };
    Err(Error::new(
        ErrorCode::NativeRejected,
        format!("Codex windowsSandbox/readiness returned {status}. {action}"),
    )
    .with_where("plugin.codex.start.windows_sandbox")
    .with_origin(
        eliot_core::FailureOrigin::Harness,
        "native app-server reported that the Windows sandbox is not ready",
    ))
}

fn sandbox_matches(
    sandbox: &Value,
    requested: &str,
    workspace: &Path,
    commit_roots: &[String],
) -> bool {
    let sandbox_type = sandbox.get("type").and_then(Value::as_str);
    let no_network = match sandbox.get("networkAccess") {
        None => true,
        Some(value) => value.as_bool() == Some(false),
    };
    match requested {
        "read-only" => sandbox_type == Some("readOnly") && no_network,
        "danger-full-access" => sandbox_type == Some("dangerFullAccess"),
        "workspace-write" => {
            if sandbox_type != Some("workspaceWrite") || !no_network {
                return false;
            }
            let is_commit_root = |root: &Path| {
                commit_roots
                    .iter()
                    .any(|allowed| paths_equal(root, Path::new(allowed)))
            };
            match sandbox.get("writableRoots") {
                None => commit_roots.is_empty(),
                Some(Value::Array(roots)) => {
                    let paths: Option<Vec<&Path>> = roots
                        .iter()
                        .map(|root| root.as_str().map(Path::new))
                        .collect();
                    paths.is_some_and(|paths| {
                        paths
                            .iter()
                            .all(|root| paths_equal(root, workspace) || is_commit_root(root))
                            && commit_roots.iter().all(|allowed| {
                                paths
                                    .iter()
                                    .any(|root| paths_equal(root, Path::new(allowed)))
                            })
                    })
                }
                Some(_) => false,
            }
        }
        _ => false,
    }
}

fn readback_approval_matches(actual: &Value, requested: &str) -> bool {
    actual.as_str() == Some(requested)
}

async fn verify_resume_preflight(
    client: &NativeClient,
    thread_id: &str,
    retained_turn: Option<&str>,
    retained_unknown: bool,
) -> Result<()> {
    let thread = read_owned_thread(client, thread_id).await?;
    let newest_turn = if retained_unknown {
        read_latest_native_turn_status(client, thread_id).await?
    } else {
        read_latest_turn_status(client, thread_id, retained_turn, true).await?
    };
    ResumePreflight {
        vendor: "Codex",
        subject: "thread",
        runtime_resumable: matches!(
            thread.pointer("/status/type").and_then(Value::as_str),
            Some("idle" | "notLoaded")
        ),
        retained_turn,
        retained_unknown,
        newest_turn: newest_turn
            .as_ref()
            .map(|(id, status)| (id.as_str(), status.as_str())),
        active_turn: false,
        proves_no_turn: newest_turn.is_none(),
    }
    .verify()
}

async fn read_latest_native_turn_status(
    client: &NativeClient,
    thread_id: &str,
) -> Result<Option<(String, String)>> {
    read_latest_turn_status(client, thread_id, None, false).await
}

async fn read_latest_turn_status(
    client: &NativeClient,
    thread_id: &str,
    retained_turn: Option<&str>,
    skip_compactions: bool,
) -> Result<Option<(String, String)>> {
    let deadline = Instant::now() + RPC_TIMEOUT;
    let mut cursor = None;
    let mut seen_cursors = HashSet::new();
    for _ in 0..MAX_TURN_PAGES {
        let mut params = json!({
            "threadId": thread_id,
            "limit": if skip_compactions { 8 } else { 1 },
            "sortDirection": "desc",
            "itemsView": "notLoaded",
        });
        if let Some(cursor) = cursor.take() {
            params["cursor"] = Value::String(cursor);
        }
        let response = client.call("thread/turns/list", params, deadline).await?;
        let turns = response
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Codex newest-turn page omitted data",
                )
            })?;
        for turn in turns {
            let id = resume_readback_field(turn, "id")?;
            let status = resume_readback_field(turn, "status")?;
            // Manual compaction persists a native turn without a Swarm work turn.
            // Only skip a completed turn proved to contain a single compaction item.
            if !skip_compactions
                || retained_turn == Some(id)
                || status != "completed"
                || !is_standalone_compaction(client, thread_id, id, deadline).await?
            {
                return Ok(Some((id.to_owned(), status.to_owned())));
            }
        }
        match response.get("nextCursor") {
            None | Some(Value::Null) => return Ok(None),
            Some(Value::String(next))
                if !turns.is_empty() && !next.is_empty() && seen_cursors.insert(next.clone()) =>
            {
                cursor = Some(next.clone());
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Codex newest-turn page has an invalid continuation",
                ));
            }
        }
    }
    Err(Error::new(
        ErrorCode::NativeReadback,
        "Codex newest-turn read exceeded the pagination limit",
    ))
}

fn resume_readback_field<'a>(turn: &'a Value, key: &str) -> Result<&'a str> {
    turn.get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                format!("Codex newest turn omitted its {key}"),
            )
        })
}

async fn is_standalone_compaction(
    client: &NativeClient,
    thread_id: &str,
    turn_id: &str,
    deadline: Instant,
) -> Result<bool> {
    let response = client
        .call(
            "thread/items/list",
            json!({"threadId": thread_id, "turnId": turn_id, "limit": 2}),
            deadline,
        )
        .await?;
    let items = response
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex compaction item page omitted data",
            )
        })?;
    Ok(matches!(items.as_slice(), [entry]
        if entry.get("turnId").and_then(Value::as_str) == Some(turn_id)
            && entry.pointer("/item/type").and_then(Value::as_str) == Some("contextCompaction"))
        && response.get("nextCursor").is_some_and(Value::is_null))
}

/// Shared error re-coding, kept under the local path for the sibling
/// modules that reach it through this host.
pub(crate) use eliot_plugin::session::contextual_error;

/// Recode a pre-dispatch read failure to its deterministic code after proven
/// no native effect. Only prerequisite reads ran; no thread/resume/input was
/// dispatched. Unlike `contextual_error` (which preserves unknown for uncertain
/// writes), this forcibly recodes even transport-unknown reads, because the
/// read proved no native write. Callers retain failed_start only after
/// confirmed cleanup; unconfirmed custody retains session+unknown separately.
fn pre_dispatch_read_error(error: Error, code: ErrorCode, message: &str) -> Error {
    error.with_code(code).with_message(message)
}

/// Preserve the start failure detail when app-server cleanup is unconfirmed.
fn unconfirmed_start_cleanup_error(error: Error, context: &str) -> Error {
    let message = format!("{}; {context}", error.message);
    error.with_code(ErrorCode::Unknown).with_message(message)
}

fn target_environment(
    environment: Option<&Value>,
    pass_env: Option<&Value>,
) -> Result<TargetEnvironment> {
    let shared = shared_target_environment(environment, pass_env, "Codex")?;
    // Only selector contributions are public store metadata. Never
    // remove by value: a credential may have the same bytes as a path.
    let mut metadata_secrets = Vec::new();
    for (name, value) in &shared.variables {
        let name = name.to_string_lossy();
        let selector = ["CODEX_HOME", "CODEX_SQLITE_HOME"]
            .into_iter()
            .any(|selector| {
                if cfg!(windows) {
                    name.eq_ignore_ascii_case(selector)
                } else {
                    name.as_ref() == selector
                }
            });
        if !selector
            && !value.is_empty()
            && (is_secret_name(name.as_ref()) || is_passed_env(name.as_ref(), pass_env))
        {
            metadata_secrets.push(value.to_string_lossy().into_owned());
        }
    }
    Ok(TargetEnvironment {
        variables: shared.variables,
        secrets: shared.secrets,
        metadata_secrets,
    })
}

/// Apply shell custody only to app-servers that can accept native commands.
/// Read-only app-servers must remain usable even when a shell is unavailable.
fn command_launch(launch: NativeLaunch) -> Result<NativeLaunch> {
    #[cfg(windows)]
    let launch = {
        let mut launch = launch;
        let path = eliot_plugin::native_cli::unique_environment_value(&launch.environment, "PATH")
            .map(OsStr::to_os_string)
            .or_else(|| std::env::var_os("PATH"))
            .unwrap_or_default();
        let (_, path) = eliot_plugin::install::windows_powershell(&path)?;
        launch
            .environment
            .retain(|(name, _)| !name.eq_ignore_ascii_case("PATH"));
        launch.environment.push((OsString::from("PATH"), path));
        launch
    };
    Ok(launch)
}

fn frozen_store_binding(profile: &serde_json::Map<String, Value>) -> Result<NativeStoreBinding> {
    let binding = profile
        .get("native_store_binding")
        .filter(|value| value.is_object())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeScopeUnverified,
                "Codex controlled start requires its admitted native store binding",
            )
        })?;
    serde_json::from_value(binding.clone()).map_err(|_| {
        Error::new(
            ErrorCode::NativeScopeUnverified,
            "Codex admitted native store binding is malformed",
        )
    })
}

fn validate_task_owner_scope(start: &CommandScope, scope: &CommandScope) -> Result<()> {
    if start.task != scope.task
        || start.r#gen != scope.r#gen
        || start.attempt_id != scope.attempt_id
    {
        return Err(Error::new(
            ErrorCode::ScopeMismatch,
            "Codex Task revision scope does not match its immutable Attempt owner",
        ));
    }
    Ok(())
}

pub(crate) fn native_scope(codex_home: &str) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    let canonical_home = if cfg!(windows) {
        codex_home.to_lowercase()
    } else {
        codex_home.to_owned()
    };
    for byte in canonical_home.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("codex-home:{hash:016x}")
}

fn codex_manifest() -> PluginManifest {
    let observed = BTreeMap::from([
        ("message".to_owned(), "native_read".to_owned()),
        ("session".to_owned(), "native_read".to_owned()),
        ("tool".to_owned(), "native_read".to_owned()),
        ("turn".to_owned(), "native_read".to_owned()),
    ]);
    PluginManifest::per_agent(
        "codex",
        env!("CARGO_PKG_VERSION"),
        &[
            "launch",
            "resume",
            "send",
            "compact",
            "steer",
            "interrupt",
            "approve",
            "deny",
            "answer",
            "inject",
            "stop",
        ],
        eliot_plugin::protocol::ManifestFeatures {
            discover: true,
            observe: true,
            start_requires_input: false,
            native_children: true,
        },
        BTreeMap::from([
            (
                "controlled".to_owned(),
                stream_sources(&["message", "request", "session", "tool", "turn"]),
            ),
            ("observed".to_owned(), observed),
        ]),
        "responses",
    )
}

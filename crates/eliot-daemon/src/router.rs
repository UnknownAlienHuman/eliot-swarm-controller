mod agent_retirement;
mod attention;
mod attribution;
mod auth;
mod auth_login;
pub(crate) use auth_login::is_interactive_desktop_refusal;
use eliot_core::ErrorCode;
mod background_wake;
mod catalog;
mod checkpoint_reads;
mod checkpoint_restore;
mod child_run;
mod cleanup;
mod command;
mod command_verbs;
mod config_ops;
mod context_notes;
mod coordination;
mod diagnose;
mod digests;
pub(crate) mod discovery;
mod disk_usage;
mod goal_audit;
mod goal_scope;
mod goals;
mod handoff;
mod harness_check;
pub(crate) use harness_check::HarnessCheckCleanupScan;
mod hierarchy;
mod inference;
mod insertion_facts;
mod instructions;
pub(crate) mod launch_queue;
mod launch_refusal;
mod launch_result;
mod task_checks;
mod task_publication;
mod task_records;
pub(crate) use launch_result::RULE_WORKTREE_GUARD_ARG;
mod loss_recovery;
mod organization;
mod overview;
pub(crate) mod owner_inbox;
mod owner_inbox_bulk;
mod owner_rules_doctor;
mod patch_digest;
mod project_assignment;
mod project_broadcast;
mod provider_resilience;
mod quota;
mod resolution;
mod routing;
mod rules;
mod sources;
mod status;
mod swarm_usage;
mod switch;
mod task_card;
mod turn_preview;
mod update_health;
mod update_probe;
mod wake;
mod work_truth;

#[path = "plugin_host/mod.rs"]
pub(in crate::router) mod plugin_host;

pub(crate) use cleanup::{prune_check_cargo_target, remove_dir_all};
pub(crate) use plugin_host::{SecretSet, build_process_environment, minimal_plugin_environment};

use crate::harness_capabilities::HarnessCapabilities;
pub(crate) use attention::run_attention;
use auth::{authorize_command, authorize_rpc_method};
pub(crate) use context_notes::run_context_notes;
pub(crate) use coordination::run_mail_reoffer;
pub(crate) use digests::run_completion_digest;
use eliot_core::{is_attachment_verb, is_start_verb, is_user_event_verb};
pub(crate) use goals::{real_goal_check, run_goal_driver, run_project_checks};
pub(crate) use wake::run_agent_wakes;
pub(crate) use work_truth::{run_task_exports, run_work_truth};

use self::plugin_host::{AgentCredentials, PluginHost, PluginHostOptions, UnknownCommands};
use crate::{
    automation::RuleDefinition,
    bus::Bus,
    common::{now_ms, valid_environment_name},
    config::OnRestart,
    monitor::{Monitoring, ObservationFacts},
    scripts::auth::{RunCredentialGuard, RunCredentialRegistry, SavedRunPrincipal},
    workspaces::WorkspaceManager,
};
use eliot_core::{
    Agent, AgentOrigin, AgentState, Command, CommandState, Error, Event, FrozenScriptContext,
    FrozenScriptRun, NativeStoreBinding, Result, RunDefinitionArgs, ScriptProcessResult,
    SecretPolicy, SessionUsage, SubmitCommand, Turn, TurnOutcome, TurnState, WorkspacePhase,
    WorkspacePreparation, WorkspacePreparationInput,
    api::{
        AgentConfigView, AgentDiscoverRequest, AgentEditsRequest, AgentEditsResponse,
        AgentGetRequest, AgentGetResponse, AgentGitRequest, AgentGitResponse, AgentHistoryRequest,
        AgentListRequest, AgentListResponse, AgentListRow, AgentProcessesRequest,
        AgentProcessesResponse, AgentResultRequest, AgentStatsRequest, AgentStatsResponse,
        AgentSummary, CommandChildrenRequest, CommandChildrenResponse, CommandGetRequest,
        CommandSubmitRequest, CommandSubmitResponse, CrashMarker, DaemonShutdownRequest,
        DaemonShutdownResponse, DiscoverPage, DoctorHarnessEntry, EventsBoundsRequest,
        EventsBoundsResponse, EventsFilter, EventsReadRequest, EventsReadResponse,
        EventsSubscribeRequest, EventsSubscribeResponse, FrozenGitPublish, GitFetchDefinitionArgs,
        GitPublishTrigger, GitView, HarnessCheckOutcome, HarnessDoctorRequest,
        HarnessDoctorResponse, HeavyAgentTotals, HeavyEpisodeView, HeavySummaryView,
        LaunchCommandArgs, MAX_OBSERVATION_PAGE_BYTES, MAX_SWARM_WAIT_MS, MAX_SWARM_WAIT_TARGETS,
        MAX_WAIT_FINAL_TEXT_BYTES, MAX_WAIT_FRAME_BYTES, MaintenancePurgeLegacyAttentionRequest,
        MaintenancePurgeLegacyAttentionResponse, MaintenanceRunRequest, MaintenanceRunResponse,
        ObservationPage, ObservationQuery, ObservationView, ObserveHeavyRequest,
        ObserveHeavyResponse, ProcessPageCursor, ProjectCheckConfiguration, ProjectCheckPassed,
        ProjectDiscoverRequest, ProjectRegistrationView, ProviderClearHoldRequest,
        ProviderHoldsRequest, RuleGetRequest, RuleStateView, SWITCH_BLANK_SCOPE_ARG,
        SWITCH_PROJECT_REVISION_ARG, ShutdownMode, SourceState, SwarmWaitRequest,
        SwarmWaitResponse, TimerGetRequest, TimerStateView, TurnGetRequest, UsageScopeView,
        UsageSummaryRequest, UsageSummaryResponse, WaitEntryResult, WorkSummaryView,
        WorkerTaskHealth, WorkerTaskStatus, fair_excerpt_cap, is_supported_harness,
    },
};
use eliot_plugin::{MAX_EVENT_BYTES, sync::LockExt};
use eliot_store::{
    Admission, AgentListFilter, CommandSubmission, OwnerProcess, ProjectRegistrationInput,
    RestartResumeCandidate, RuleProcessingState, SubmissionContext, TimerDefinitionInput,
    TimerSlotAdmission, TimerSlotCommit,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, RwLock, broadcast, watch},
    time::{Instant, timeout_at},
};

pub(crate) const PAGE_MAX: usize = 1_000;
const EVENT_SCAN_MAX: usize = 1_000;
const EVENT_RESPONSE_MAX_BYTES: usize = 900 * 1024;
const EVENT_RESPONSE_WRAPPER_RESERVE_BYTES: usize = 4 * 1024;
const EVENT_RESPONSE_ENTRIES_MAX_BYTES: usize =
    EVENT_RESPONSE_MAX_BYTES - EVENT_RESPONSE_WRAPPER_RESERVE_BYTES;
const LIVE_WAIT_MAX_MS: u64 = 30_000;
const STATUS_BLOCKER_MAX: usize = 64;
const RUN_WORKER_FORCE_GRACE: Duration = Duration::from_secs(15);
/// Keep startup recovery bounded by actual resume-command settlement rather
/// than admitting the entire retained fleet at once.
const RESTART_RESUME_BATCH_SIZE: usize = 4;

struct BootResumeWorker {
    id: String,
    task: tokio::task::JoinHandle<()>,
    target: Option<(String, i64)>,
}

use crate::rpc_latency::StoreHandle;

const MODE_OPEN: u8 = 0;
const MODE_QUIESCE: u8 = 1;
const MODE_RESTART: u8 = 2;
const MODE_DRAIN: u8 = 3;
const MODE_FORCE: u8 = 4;
const RESTART_LEASE: Duration = Duration::from_secs(120);
const RESTART_SEAL_GRACE: Duration = Duration::from_secs(10);
const RESTART_WRITES_BUSY: &str = "an admitted mutation is still running";

struct RestartLease {
    id: String,
    lossless: bool,
    expires: tokio::time::Instant,
    deadline: tokio::time::Instant,
}

impl RestartLease {
    fn new(id: String, drain_seconds: Option<u64>) -> Self {
        let now = tokio::time::Instant::now();
        let deadline = now
            + drain_seconds.map_or(RESTART_LEASE, |seconds| {
                Duration::from_secs(seconds)
                    + command_verbs::update_stop_settle_wait()
                    + RESTART_SEAL_GRACE
            });
        Self {
            id,
            lossless: drain_seconds.is_some(),
            expires: (now + RESTART_LEASE).min(deadline),
            deadline,
        }
    }

    fn refresh(&mut self, now: tokio::time::Instant) {
        if self.lossless && now < self.expires {
            self.expires = (now + RESTART_LEASE).min(self.deadline);
        }
    }
}

fn update_launch_refusal() -> Error {
    Error::new(
        ErrorCode::DaemonUpdateInProgress,
        "daemon update in progress, retry after the update finishes",
    )
}

/// Build an error from a code read back from retained or peer supplied data.
/// Unknown bounded codes remain forward compatible; an overlong value is a
/// protocol error and is never truncated into a recognized code.
fn error_from_wire_code(code: &str, message: &str) -> Error {
    match ErrorCode::decode_wire(code) {
        Some(code) => Error::new(code, message),
        None => Error::new(
            ErrorCode::InvalidReply,
            "error code exceeds supported length",
        ),
    }
}

#[derive(Clone)]
pub(crate) struct Router {
    inner: Arc<RouterInner>,
}

type FleetObservationFacts = HashMap<String, Arc<ObservationFacts>>;

struct FleetObservationCache {
    revision: (i64, u64),
    facts: Arc<FleetObservationFacts>,
}

struct ObservedFleetPage {
    rows: Vec<Value>,
    next: Option<String>,
    truncated: bool,
    facts: FleetObservationFacts,
}

struct EncodedFleetRow {
    value: Value,
    bytes: usize,
    cursor: String,
    facts: Option<Arc<ObservationFacts>>,
}

struct RouterInner {
    rpc_latencies: crate::rpc_latency::RpcLatencies,
    update_boot: Mutex<update_health::BootHealth>,
    acl_notices: Arc<crate::acl_notice::AclNotices>,
    data_root: PathBuf,
    stand_store_root: Option<PathBuf>,
    store: StoreHandle,
    autonomy_reader: Arc<tokio::sync::Semaphore>,
    agent_list_readers: Arc<tokio::sync::Semaphore>,
    projection_readers: Arc<eliot_store::ProjectionReaders>,
    fleet_observations: Mutex<Option<FleetObservationCache>>,
    confirmed_stuck: Mutex<Arc<eliot_store::StuckStates>>,
    integration_cleanup: AsyncMutex<()>,
    bus: Bus,
    mail: crate::config::MailConfig,
    attention: crate::config::AttentionConfig,
    attention_threshold_cache: Mutex<attention::ThresholdCache>,
    background_wake_max_wait_ms: i64,
    /// Automatic handoff covers only sessions lost since this daemon started.
    started_at_ms: i64,
    owner_token: String,
    secrets: SecretSet,
    agent_credentials: AgentCredentials,
    run_credentials: RunCredentialRegistry,
    unknown_commands: UnknownCommands,
    unknown_causes: Mutex<HashMap<String, String>>,
    rule_definitions: Mutex<HashMap<(String, String), (i64, RuleDefinition)>>,
    rule_inventory_ready: AtomicBool,
    assignment_observations: Mutex<crate::automation::assignment::Observations>,
    rule_source_files: Mutex<HashMap<String, HashMap<String, String>>>,
    catalog_cache: Mutex<catalog::CatalogCache>,
    allowance_reads: Mutex<quota::AllowanceReads>,
    profile_cache: Mutex<crate::config::ProfileCache>,
    catalog_refresh: tokio::sync::Notify,
    catalog_updates: tokio::sync::watch::Sender<catalog::AggregateUpdate>,
    var_writes: Mutex<coordination::VarWriteQueue>,
    var_worker: AsyncMutex<Option<tokio::task::JoinHandle<()>>>,
    plugin_host: PluginHost,
    monitoring: Monitoring,
    workspaces: WorkspaceManager,
    workspace_recovery_error: Mutex<Option<String>>,
    plugin_crashes: Mutex<PluginCrashStatus>,
    previous_crash: Mutex<Option<CrashMarker>>,
    worker_tasks: Mutex<Vec<WorkerTaskStatus>>,
    /// Worker names already reported as unregistered. In-memory only, so a
    /// restart logs each missing registration once more.
    worker_registration_missing_logged: Mutex<HashSet<String>>,
    turn_history_unsupported: Mutex<TurnHistoryUnsupported>,
    automatic_cleanup: Mutex<cleanup::AutomaticCleanupState>,
    cleanup_worker: Mutex<Option<String>>,
    mode: AtomicU8,
    restart_lease: Mutex<Option<RestartLease>>,
    restart_writes: RwLock<()>,
    shutdown_ready: AtomicBool,
    progress: watch::Sender<u64>,
    run_cancellation: watch::Sender<bool>,
    workspace_check_locks: Mutex<HashMap<PathBuf, std::sync::Weak<AsyncMutex<()>>>>,
    run_workers: Mutex<HashMap<String, RunWorkerHandle>>,
    inference_ops: AsyncMutex<()>,
    inference_runner: AsyncMutex<()>,
    inference_workers: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
    /// Memory inference calls whose native process family exit is unproven
    /// (`Unknown { quiescent: false }`). Cleanup and native dispatch stay
    /// fenced for these ids; the fence lifts only on daemon restart.
    inference_unquiescent: Mutex<HashSet<String>>,
    /// Progressing keyset cursor for the completion-digest sweep: the last
    /// examined `(created_at, id)`, or `None` at the oldest row. The driver
    /// advances it past every examined page and wraps when it passes the
    /// sweep high-water below, so pending or mailbox-blocked registrations
    /// at the front never starve later eligible ones even while new
    /// registrations keep arriving. In-memory only: a restart resumes at the
    /// oldest row, and restart deduplication still holds through the digest
    /// mail id.
    digest_poll_cursor: Mutex<Option<(i64, String)>>,
    /// Sweep high-water: the newest pending `(created_at, id)` observed when
    /// the current sweep started (`None` before the first sweep). The sweep
    /// wraps once the cursor passes this bound, so a continuously growing
    /// tail cannot trap older registrations behind the cursor forever.
    digest_sweep_end: Mutex<Option<(i64, String)>>,
    /// Bumped by `goal.set`/`goal.resume` when the Goal ends up active and
    /// idle-keyed. The goal driver sweeps the retained idle subjects on
    /// every change; reads never bump it. Startup performs no sweep: the
    /// restart marks every owned session lost, so nothing is eligible.
    goal_reconcile: watch::Sender<u64>,
    /// Bumped when queued launch arbitration inputs change (enqueued intent,
    /// budget, settings, assignment, hold clear, or admitted slot) so `stop`
    /// acceptance never wakes arbitration ahead of committed `capacity.released`.
    launch_arbitration: watch::Sender<u64>,
    direct_launches: Mutex<launch_queue::DirectLaunches>,
    usage_summary_cache: Mutex<UsageSummaryCache>,
    recent_patch_reads: patch_digest::PatchReadCache,
}

const USAGE_SUMMARY_CACHE_CAPACITY: usize = 8;

/// Historical native-turn readbacks already refused as unsupported, by
/// (agent, generation): the stand refusal is stable for the generation,
/// so a retry would only repeat the refused plugin open and its log.
/// Bounded and in-memory only: caching a newer generation drops that
/// agent's older generations, entries past the cap evict oldest-first,
/// and a restart logs each refusal once more.
#[derive(Default)]
struct TurnHistoryUnsupported {
    seen: HashSet<(String, i64)>,
    order: VecDeque<(String, i64)>,
}

impl TurnHistoryUnsupported {
    /// Bound on retained refusals; far above one stand's agent generations.
    const CAPACITY: usize = 4_096;

    fn contains_key(&self, key: &(String, i64)) -> bool {
        self.seen.contains(key)
    }

    fn insert(&mut self, key: (String, i64)) {
        if !self.seen.insert(key.clone()) {
            return;
        }
        // A newer generation supersedes the agent's older refusals.
        self.order.retain(|prior| {
            let superseded = prior.0 == key.0 && prior.1 < key.1;
            if superseded {
                self.seen.remove(prior);
            }
            !superseded
        });
        self.order.push_back(key);
        while self.order.len() > Self::CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct UsageSummaryCacheKey {
    agent: Option<String>,
    generation: Option<i64>,
    project: Option<String>,
    root: Option<String>,
    pairs: Vec<(i64, i64)>,
    agents_included: usize,
    truncated: bool,
}

#[derive(Default)]
struct UsageSummaryCache {
    entries: HashMap<UsageSummaryCacheKey, (i64, i64, UsageSummaryResponse)>,
    order: VecDeque<UsageSummaryCacheKey>,
}

impl UsageSummaryCache {
    fn get(
        &mut self,
        key: &UsageSummaryCacheKey,
        revision: (i64, i64),
    ) -> Option<UsageSummaryResponse> {
        let (total_changes, data_version, response) = self.entries.get(key)?;
        if (*total_changes, *data_version) != revision {
            self.entries.remove(key);
            self.order.retain(|entry| entry != key);
            return None;
        }
        let response = response.clone();
        self.order.retain(|entry| entry != key);
        self.order.push_back(key.clone());
        Some(response)
    }

    fn insert(
        &mut self,
        key: UsageSummaryCacheKey,
        revision: (i64, i64),
        response: UsageSummaryResponse,
    ) {
        self.entries
            .insert(key.clone(), (revision.0, revision.1, response));
        self.order.retain(|entry| entry != &key);
        self.order.push_back(key);
        while self.order.len() > USAGE_SUMMARY_CACHE_CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            }
        }
    }
}

#[derive(Default)]
struct PluginCrashStatus {
    markers: Vec<CrashMarker>,
    truncated: bool,
}

struct RunWorkerHandle {
    task: tokio::task::JoinHandle<()>,
    completed: watch::Receiver<bool>,
}

#[derive(Clone)]
enum Principal {
    Owner,
    RemoteManager(eliot_core::RemoteManagerGrant),
    Swarm(&'static str),
    MemoryInference {
        client_id: String,
        token_version: i64,
    },
    Agent {
        id: String,
        generation: i64,
    },
    Attempt(eliot_core::CommandScope, String),
    ProjectRule {
        registration: Box<ProjectRegistrationView>,
    },
    Run {
        run_command_id: String,
    },
}

pub(crate) struct RpcLogContext {
    pub(crate) principal: String,
    pub(crate) method: String,
}

pub(crate) enum SettlementPayload {
    Native(Option<Value>),
    Git(Box<eliot_core::api::GitIntegrateOutcome>),
}

impl From<Option<Value>> for SettlementPayload {
    fn from(outcome: Option<Value>) -> Self {
        Self::Native(outcome)
    }
}

struct EventFilter {
    agents: HashSet<String>,
    kinds: HashSet<String>,
    sources: HashSet<String>,
    /// Encoded variable scopes whose Agent-less `var.changed` facts ride
    /// along with an Agent filter: the scopes that Agent can read.
    var_scopes: HashSet<String>,
}

pub(crate) struct PreparedSubmission {
    pub(crate) request: SubmitCommand,
    pub(crate) workspace: Option<WorkspacePreparationInput>,
}

enum SubmissionScope {
    Verify,
    Verified,
    DirectRpc,
}

use eliot_core::api::discovery::{
    Method, MethodHandler, ProjectGetRequest, ProjectListViewRequest, method as registered_method,
};

/// One locked snapshot of a frozen wait set: per-entry results plus the
/// wake filter (watched Agents and commands, and the caller's mailbox for a
/// `mailbox` wait) and that mailbox's delivery watermark. All Store reads
/// happen under a single lock so entries never mix generations across a
/// concurrent commit.
struct WaitSnapshot {
    results: Vec<WaitEntryResult>,
    watch_agents: HashSet<String>,
    watch_commands: HashSet<String>,
    mailbox: Option<String>,
    mail_current: Option<i64>,
    mail_arrived: bool,
}

impl WaitSnapshot {
    /// Wake only on facts that can move one of our entries (command
    /// settlement, or a watched Agent's command/turn/session/request/agent
    /// frame) or on a delivery to our own mailbox; streaming progress and
    /// every other Agent's traffic keep waiting without a re-snapshot.
    fn watches(&self, event: &Event) -> bool {
        if event.kind == "mail.delivered" {
            return event.agent.is_some() && event.agent == self.mailbox;
        }
        if event
            .data
            .get("command_id")
            .and_then(Value::as_str)
            .is_some_and(|id| self.watch_commands.contains(id))
        {
            return true;
        }
        ["command.", "turn.", "session.", "request.", "agent."]
            .iter()
            .any(|prefix| event.kind.starts_with(prefix))
            && event
                .agent
                .as_deref()
                .is_some_and(|agent| self.watch_agents.contains(agent))
    }
}

/// Subscribe-then-snapshot long-poll shared by `swarm.wait`, `mail.inbox`
/// and `var.get` (see `Router::long_poll`).
pub(super) struct LongPoll {
    receiver: broadcast::Receiver<Event>,
    deadline: Instant,
}

impl LongPoll {
    /// Wait for the next bus event `wakes` accepts (a lag also wakes):
    /// true means snapshot again, false means the deadline passed and the
    /// last snapshot is the answer.
    pub(super) async fn wake(&mut self, wakes: impl Fn(&Event) -> bool) -> Result<bool> {
        loop {
            if Instant::now() >= self.deadline {
                return Ok(false);
            }
            match timeout_at(self.deadline, self.receiver.recv()).await {
                Ok(Ok(event)) if !wakes(&event) => continue,
                Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) => return Ok(true),
                Ok(Err(broadcast::error::RecvError::Closed)) => {
                    return Err(Error::new(ErrorCode::Unavailable, "event bus is closed"));
                }
                Err(_) => return Ok(false),
            }
        }
    }
}

/// A resolved bound turn carried through unknown-masking to encoding.
struct BoundTurn {
    agent: String,
    generation: i64,
    turn_id: String,
    turn: Turn,
}

/// One wait entry pending its turn data: either a leaf status or an
/// index into the shared bound-turn list.
struct PendingEntry {
    kind: &'static str,
    id: String,
    leaf: String,
    bound: Option<usize>,
    command_unknown: bool,
    excerpt_allowed: bool,
    branch: Result<Option<String>>,
}

/// Digest options for one wait snapshot; the default is a plain wait.
#[derive(Clone, Copy, Default)]
struct WaitScope<'a> {
    /// Registration-time mask: masked entries read `not_visible`.
    hidden: Option<&'a [bool]>,
    /// Mailbox whose live scope gates each turn identity and excerpt.
    excerpt_recipient: Option<&'a str>,
    /// Fair water-fill excerpts instead of the first-come frame budget.
    fair_budget: bool,
}

/// In-memory unknown marks captured before a snapshot's Store guard.
struct UnknownMarks {
    causes: HashMap<String, String>,
    memory: Vec<String>,
}

/// A request retains its original JSON until the handler's existing validation
/// gate decodes the registry's request type.
struct RpcParams<'a, T> {
    value: &'a Value,
    request: std::marker::PhantomData<fn() -> T>,
}

impl<'a, T> RpcParams<'a, T> {
    fn new(value: &'a Value) -> Self {
        Self {
            value,
            request: std::marker::PhantomData,
        }
    }

    fn as_value(&self) -> &'a Value {
        self.value
    }

    fn decode_with(&self, decode: impl FnOnce(&Value) -> Result<T>) -> Result<T> {
        decode(self.value)
    }

    fn decode(&self) -> Result<T>
    where
        T: serde::de::DeserializeOwned + schemars::JsonSchema,
    {
        eliot_core::api::discovery::decode_params(self.value.clone())
    }
}

/// A handler can keep its serialization errors and wire redaction at the
/// original boundary while the dispatcher checks which response it encodes.
struct RpcReply<T> {
    value: Value,
    response: std::marker::PhantomData<fn() -> T>,
}

impl<T> RpcReply<T> {
    fn encode(value: T) -> serde_json::Result<Self>
    where
        T: serde::Serialize,
    {
        serde_json::to_value(value).map(|value| Self {
            value,
            response: std::marker::PhantomData,
        })
    }

    fn from_stored(value: Value) -> Result<Self>
    where
        T: serde::de::DeserializeOwned,
    {
        T::deserialize(&value).map_err(|_| {
            Error::new(ErrorCode::SourceIntegrity, "stored RPC response is invalid")
        })?;
        Ok(Self {
            value,
            response: std::marker::PhantomData,
        })
    }

    fn as_value(&self) -> &Value {
        &self.value
    }

    fn as_value_mut(&mut self) -> &mut Value {
        &mut self.value
    }

    fn into_value(self) -> Value {
        self.value
    }
}

macro_rules! rpc_argument {
    (request, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $request
    };
    (principal, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $principal
    };
    (context, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $context
    };
    (owner_process, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $context.owner_process
    };
    (name, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $name
    };
    (aged, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        true
    };
    (current, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        false
    };
}

macro_rules! await_rpc {
    (direct, $call:expr) => {
        $call.await
    };
    (boxed, $call:expr) => {
        Box::pin($call).await
    };
}

macro_rules! dispatch_rpc {
    ($router:ident, $binding:ident, $params:ident, $principal:ident, $context:ident,
        $($(#[$attr:meta])* $variant:ident: $name:literal, $request:ty => $response:ty,
            $mutates:literal, [$($allowed:ident),+], $remote:literal, $deadline:literal,
            $style:ident $handler:ident($($argument:ident),*),
            $summary:literal, $example:tt;)*) => {{
        match $binding {
            $($(#[$attr])* MethodHandler::$variant => {
                let request = RpcParams::<$request>::new($params);
                let response: Result<RpcReply<$response>> = await_rpc!(
                    $style,
                    $router.$handler($(rpc_argument!($argument, request, $principal, $context, $name)),*)
                );
                response.map(RpcReply::into_value)
            },)*
        }
    }};
}

impl Router {
    fn workspace_check_lock(&self, workspace: &str) -> Arc<AsyncMutex<()>> {
        let path = eliot_core::display_path(workspace);
        let key = if cfg!(windows) {
            path.replace('/', "\\").to_ascii_lowercase()
        } else {
            path.to_string()
        };
        let key = eliot_client::normalize_identity_data_dir(std::path::Path::new(&key));
        let mut locks = self.inner.workspace_check_locks.lock_recover();
        if let Some(lock) = locks.get(&key).and_then(std::sync::Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, lock| lock.strong_count() > 0);
        let lock = Arc::new(AsyncMutex::new(()));
        locks.insert(key, Arc::downgrade(&lock));
        lock
    }

    /// Build the Router with the Owner settings captured at daemon startup.
    pub(crate) fn new(
        data_root: std::path::PathBuf,
        owner_token: String,
        store: StoreHandle,
        bus: Bus,
        mail: crate::config::MailConfig,
        config: &crate::config::DaemonConfig,
        agent_mcp_url: Option<String>,
    ) -> Result<Self> {
        let stand_store_root = crate::config::stand_store_root(&data_root)?;
        let secrets: SecretSet = Arc::new(Mutex::new(HashSet::from([owner_token.clone()])));
        let agent_credentials: AgentCredentials = Arc::new(Mutex::new(Default::default()));
        let run_credentials = RunCredentialRegistry::default();
        let unknown_commands: UnknownCommands = Arc::new(Mutex::new(Default::default()));
        let (progress, _) = watch::channel(0_u64);
        let (run_cancellation, _) = watch::channel(false);
        let (goal_reconcile, _) = watch::channel(0_u64);
        let (launch_arbitration, _) = watch::channel(0_u64);
        let monitoring = Monitoring::new(Arc::clone(&store), bus.clone(), Arc::clone(&secrets));
        let acl_notices = Arc::new(crate::acl_notice::AclNotices::default());
        let workspaces = WorkspaceManager::new(
            data_root.clone(),
            Arc::clone(&store),
            bus.clone(),
            Arc::clone(&secrets),
            progress.clone(),
            monitoring.clone(),
            Arc::clone(&acl_notices),
        );
        let plugin_host = PluginHost::new(
            PluginHostOptions::new(
                data_root.clone(),
                owner_token.clone(),
                stand_store_root.clone(),
                agent_mcp_url,
            ),
            Arc::clone(&store),
            bus.clone(),
            Arc::clone(&secrets),
            Arc::clone(&agent_credentials),
            Arc::clone(&unknown_commands),
            progress.clone(),
            monitoring.clone(),
            Arc::clone(&acl_notices),
        );
        let catalog_cache = Mutex::new(catalog::CatalogCache::new(&data_root));
        Ok(Self {
            inner: Arc::new(RouterInner {
                projection_readers: Arc::new(eliot_store::ProjectionReaders::new(
                    data_root.join("eliot.db"),
                )),
                fleet_observations: Mutex::default(),
                rpc_latencies: Default::default(),
                update_boot: Default::default(),
                acl_notices,
                data_root,
                stand_store_root,
                store,
                autonomy_reader: Arc::new(tokio::sync::Semaphore::new(1)),
                agent_list_readers: Arc::new(tokio::sync::Semaphore::new(4)),
                confirmed_stuck: Mutex::new(Arc::default()),
                integration_cleanup: AsyncMutex::new(()),
                bus,
                mail,
                attention: config.attention,
                attention_threshold_cache: Mutex::default(),
                background_wake_max_wait_ms: config.background_wake_max_wait_secs * 1_000,
                started_at_ms: now_ms(),
                owner_token,
                secrets,
                agent_credentials,
                run_credentials,
                unknown_commands,
                unknown_causes: Mutex::new(HashMap::new()),
                rule_definitions: Mutex::new(HashMap::new()),
                rule_inventory_ready: AtomicBool::new(false),
                assignment_observations: Mutex::default(),
                rule_source_files: Mutex::new(HashMap::new()),
                catalog_cache,
                allowance_reads: Mutex::new(quota::AllowanceReads::default()),
                profile_cache: Mutex::new(crate::config::ProfileCache::default()),
                catalog_refresh: tokio::sync::Notify::new(),
                catalog_updates: tokio::sync::watch::channel(None).0,
                var_writes: Mutex::new(coordination::VarWriteQueue::default()),
                var_worker: AsyncMutex::new(None),
                plugin_host,
                monitoring,
                workspaces,
                workspace_recovery_error: Mutex::new(None),
                plugin_crashes: Mutex::new(PluginCrashStatus::default()),
                previous_crash: Mutex::new(None),
                worker_tasks: Mutex::new(
                    crate::daemon::workers::WORKER_NAMES
                        .iter()
                        .map(|name| WorkerTaskStatus {
                            name: (*name).to_owned(),
                            health: WorkerTaskHealth::Starting,
                            registration_missing: false,
                            failure_code: None,
                            last_failure: None,
                            restart_count: 0,
                        })
                        .collect(),
                ),
                worker_registration_missing_logged: Mutex::new(HashSet::new()),
                turn_history_unsupported: Mutex::new(TurnHistoryUnsupported::default()),
                automatic_cleanup: Mutex::new(cleanup::AutomaticCleanupState::default()),
                cleanup_worker: Mutex::new(None),
                mode: AtomicU8::new(MODE_OPEN),
                restart_lease: Mutex::new(None),
                restart_writes: RwLock::new(()),
                shutdown_ready: AtomicBool::new(false),
                progress,
                run_cancellation,
                run_workers: Mutex::new(HashMap::new()),
                workspace_check_locks: Mutex::new(HashMap::new()),
                inference_ops: AsyncMutex::new(()),
                inference_runner: AsyncMutex::new(()),
                inference_workers: Mutex::new(HashMap::new()),
                inference_unquiescent: Mutex::new(HashSet::new()),
                digest_poll_cursor: Mutex::new(None),
                digest_sweep_end: Mutex::new(None),
                goal_reconcile,
                launch_arbitration,
                direct_launches: Mutex::new(launch_queue::DirectLaunches::default()),
                usage_summary_cache: Mutex::new(UsageSummaryCache::default()),
                recent_patch_reads: Default::default(),
            }),
        })
    }

    async fn handle(
        &self,
        method: &str,
        mut wire_params: Value,
        peer: Option<crate::platform::custody::LocalPeer>,
        log_principal: &mut String,
    ) -> Result<Value> {
        let remote = wire_params
            .get("_auth")
            .and_then(|a| a.get("remote_call"))
            .cloned();
        let mcp_call_id = wire_params
            .get_mut("_auth")
            .and_then(Value::as_object_mut)
            .and_then(|auth| auth.remove("swarm_mcp_call_id"));
        let (principal, params, owner_peer) = self.authenticate(method, wire_params, peer).await?;
        *log_principal = diagnostic_principal(&principal);
        auth_login::authorize_local(method, &principal, owner_peer.as_ref(), remote.is_some())?;
        let owner_process = (matches!(principal, Principal::Owner)
            && registered_method(method).is_some_and(|method| method.mutates))
        .then(|| self.owner_process(owner_peer.as_ref()));
        let remote: Option<eliot_core::RemoteCallContext> = remote
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "invalid remote context"))?;
        let mcp_trace = if let Some(call_id) = mcp_call_id.as_ref() {
            let call_id = call_id
                .as_str()
                .filter(|id| ulid::Ulid::from_string(id).is_ok())
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "Swarm MCP call id is invalid"))?;
            self.begin_swarm_mcp_tool_call(&principal, remote.as_ref(), call_id, method)
                .await
        } else {
            None
        };
        let context = SubmissionContext {
            remote: remote.as_ref(),
            owner_process: owner_process.as_ref(),
            owner_automation: false,
            direct_command_rpc: method == "command.submit",
            ..SubmissionContext::default()
        };
        let result = self
            .handle_authorized(method, params, principal, context)
            .await;
        if let Some(trace) = mcp_trace {
            self.finish_swarm_mcp_tool_call(&trace, result.is_err())
                .await;
        }
        let result = result?;
        Ok(match remote {
            Some(remote) => json!({"result": result, "remote_call": remote}),
            None => result,
        })
    }

    fn owner_process(&self, peer: Option<&crate::platform::custody::LocalPeer>) -> OwnerProcess {
        #[cfg(any(windows, target_os = "linux"))]
        let (pid, image_path) = (
            peer.map(|peer| peer.process_id()),
            peer.and_then(|peer| peer.image_path()).map(|path| {
                const MAX_IMAGE_PATH_BYTES: usize = 4096;
                const TRUNCATED: &str = " [truncated]";
                let mut path = self.secret_policy_snapshot().redact_text(&path);
                if path.len() > MAX_IMAGE_PATH_BYTES {
                    path.truncate(path.floor_char_boundary(MAX_IMAGE_PATH_BYTES - TRUNCATED.len()));
                    path.push_str(TRUNCATED);
                }
                path
            }),
        );
        #[cfg(not(any(windows, target_os = "linux")))]
        let (pid, image_path) = {
            let _ = peer;
            (None, None)
        };
        OwnerProcess { pid, image_path }
    }

    async fn rpc_restart_status(
        &self,
        params: RpcParams<'_, eliot_core::api::DaemonRestartStatusRequest>,
    ) -> Result<RpcReply<eliot_core::api::DaemonRestartStatusResponse>> {
        let request = params.decode()?;
        let response = self.restart_status(&request.restart_id)?;
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "restart status could not be encoded"))
    }

    #[cfg(debug_assertions)]
    async fn panic_test(
        &self,
        params: RpcParams<'_, eliot_core::api::DaemonPanicTestRequest>,
    ) -> Result<RpcReply<eliot_core::api::DaemonPanicTestResponse>> {
        params.decode()?.validate()?;
        // IPC triggers the panic after sending this acknowledgement.
        RpcReply::encode(eliot_core::api::DaemonPanicTestResponse {
            state: "panicking".to_owned(),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "panic acknowledgement could not be encoded",
            )
        })
    }

    async fn rpc_agent_archive(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentArchiveRequest>,
    ) -> Result<RpcReply<eliot_core::api::AgentTreeResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let mut store = self.inner.store.lock().await;
        let change =
            store.archive_agent_tree(&request.id, &request.agent, request.archived, now_ms())?;
        self.publish_locked(&change.events);
        RpcReply::encode(change.value)
            .map_err(|_| Error::new(ErrorCode::Internal, "Agent tree result encoding failed"))
    }

    async fn rpc_command_submit(
        &self,
        params: RpcParams<'_, CommandSubmitRequest>,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<RpcReply<CommandSubmitResponse>> {
        let request = params.decode();
        let result = match request {
            Ok(request) => self.submit_decoded(request, principal, context).await,
            Err(error) => Err(error),
        };
        // Mark a preflight refusal only when this exact ID was never admitted.
        let result = match result {
            Err(error) => Err(self
                .mark_admission_preflight(params.as_value(), error)
                .await),
            ok => ok,
        };
        if let Err(error) = &result
            && eliot_core::AdmissionRefusal::of(error).is_some()
            && let Some(id) = params.as_value().get("id").and_then(Value::as_str)
            && ulid::Ulid::from_string(id).is_ok()
        {
            let log_principal = diagnostic_principal(principal);
            crate::logging::record(
                &self.secret_policy_snapshot(),
                crate::logging::ADMISSION_REFUSAL_CODE,
                &[
                    ("principal", log_principal.as_str()),
                    ("method", "command.submit"),
                    ("command", id),
                ],
                Some(error),
            );
        }
        RpcReply::from_stored(result?)
    }

    async fn dispatch_registered(
        &self,
        operation: &Method,
        params: &Value,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        let binding = operation.handler;
        eliot_core::swarm_methods!(dispatch_rpc, self, binding, params, principal, context)
    }

    async fn task_fact(
        &self,
        params: RpcParams<'_, eliot_core::TaskFactRequest>,
        principal: &Principal,
        method: &str,
    ) -> Result<RpcReply<eliot_core::TaskFactReceipt>> {
        use eliot_core::TaskFactKind;

        let Principal::Attempt(scope, credential_digest) = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task submission requires an Attempt",
            ));
        };
        let kind = match method {
            "task.done" => TaskFactKind::Done,
            "task.note" => TaskFactKind::Note,
            "task.blocked" => TaskFactKind::Blocked,
            _ => {
                return Err(Error::new(
                    ErrorCode::Internal,
                    "invalid Task submission method",
                ));
            }
        };
        let request = params.decode()?;
        request.validate(kind)?;
        let policy = self.secret_policy_snapshot();
        if policy.contains_text(&request.id)
            || request
                .text
                .as_deref()
                .is_some_and(|text| policy.contains_native_secret(text))
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task submission contains a credential",
            ));
        }
        let mut store = self.inner.store.lock().await;
        let change = store.submit_task_fact(scope, credential_digest, kind, &request, now_ms())?;
        self.publish_locked(&change.events);
        RpcReply::encode(change.value).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Task submission receipt could not be encoded",
            )
        })
    }

    async fn handle_authorized(
        &self,
        method: &str,
        params: Value,
        principal: Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        let operation = registered_method(method);
        authorize_rpc_method(&principal, method, operation)?;
        let operation =
            operation.ok_or_else(|| discovery::unavailable_method(method, &principal))?;
        let _write = if method != "daemon.shutdown" && operation.mutates {
            let guard = self.inner.restart_writes.read().await;
            if self.is_restart_requested() {
                if matches!(method, "launch.enqueue" | "project.assignment.launch")
                    || (method == "child.run" && params.get("text").is_some())
                    || (method == "command.submit" && params["verb"] == "launch")
                {
                    return Err(update_launch_refusal());
                }
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "the Store is sealed for replacement",
                ));
            }
            // Command submission performs its verb-level check under the
            // Store writer. Other mutations must not enter behind the fence.
            if self.lossless_quiescing() && method != "command.submit" {
                return Err(Error::new(
                    ErrorCode::DaemonUpdateInProgress,
                    "daemon is waiting for admitted work to finish before update",
                ));
            }
            Some(guard)
        } else {
            None
        };
        if let Some(process) = context.owner_process {
            let mutation_id = params
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| ulid::Ulid::from_string(id).is_ok());
            let mut store = self.inner.store.lock().await;
            match store.record_owner_submission(method, mutation_id, process, now_ms()) {
                Ok(event) => self.publish_locked(&[event]),
                Err(error) => {
                    let pid = process.pid.map(|pid| pid.to_string()).unwrap_or_default();
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "owner.submission_record_failed",
                        &[
                            ("method", method),
                            ("command_id", mutation_id.unwrap_or_default()),
                            ("pid", &pid),
                            ("path", process.image_path.as_deref().unwrap_or_default()),
                        ],
                        Some(&error),
                    );
                }
            }
        }
        // Debug mode times every RPC at this single choke point. Standard
        // mode pays one Instant read and a branch; no parameters, prompts or
        // results ever enter the record.
        let started = std::time::Instant::now();
        let result = self
            .dispatch_registered(operation, &params, &principal, context)
            .await;
        let result = result.map_err(|mut error| {
            if error.code == ErrorCode::Invalid && method == "agent.get" {
                let id = match &principal {
                    Principal::Agent { id, .. } => id.as_str(),
                    _ => "a1",
                };
                let example = json!({"method":"agent.get","params":{"id":id}});
                error.message = format!("{}. Try {example}.", error.message).into();
            }
            error
        });
        // Every RPC is timed here for debug mode: method, elapsed
        // milliseconds and ok/error. The method vocabulary is ours; params
        // and results never enter the record.
        if crate::logging::is_debug() {
            let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            let mut fields: [(&str, u64); 2] = [("elapsed_ms", elapsed_ms), ("ok", 0)];
            if result.is_ok() {
                fields[1].1 = 1;
            }
            let policy = SecretPolicy::new(self.daemon_secrets());
            let method = registered_method(method).map_or("unsupported", |method| method.name);
            let log_principal = diagnostic_principal(&principal);
            let ids = [("principal", log_principal.as_str()), ("method", method)];
            match &result {
                Ok(_) => crate::logging::record_debug(&policy, "rpc.handled", &ids, &fields),
                Err(error) => {
                    crate::logging::record_debug_error(&policy, "rpc.failed", &ids, &fields, error)
                }
            }
        }
        result
    }

    pub(crate) async fn handle_rpc_with_log_context(
        &self,
        request: &eliot_plugin::RpcRequest,
        peer: Option<crate::platform::custody::LocalPeer>,
    ) -> (Result<Value>, RpcLogContext) {
        let method = registered_method(&request.method)
            .map_or("unsupported", |method| method.name)
            .to_owned();
        let mut principal = "unauthenticated".to_owned();
        let result = if let Some(remote) = request
            .params
            .get("_auth")
            .and_then(|a| a.get("remote_call"))
            && remote.get("call_id") != Some(&request.id)
        {
            Err(Error::new(
                ErrorCode::NotAllowed,
                "remote call does not match its RPC request",
            ))
        } else {
            self.handle(
                &request.method,
                request.params.clone(),
                peer,
                &mut principal,
            )
            .await
        };
        (result, RpcLogContext { principal, method })
    }
    pub(crate) fn progress_receiver(&self) -> watch::Receiver<u64> {
        self.inner.progress.subscribe()
    }

    pub(crate) fn launch_arbitration_receiver(&self) -> watch::Receiver<u64> {
        self.inner.launch_arbitration.subscribe()
    }

    pub(crate) fn signal_launch_arbitration(&self) {
        self.inner.launch_arbitration.send_modify(|value| {
            *value = value.wrapping_add(1);
        });
    }

    pub(crate) fn attention_config(&self) -> crate::config::AttentionConfig {
        self.inner.attention
    }

    pub(crate) fn monitoring(&self) -> Monitoring {
        self.inner.monitoring.clone()
    }

    pub(crate) fn set_git_base_notice_config(&self, config: crate::config::GitBaseNoticeConfig) {
        self.inner.monitoring.set_git_base_notice_config(config);
    }

    pub(crate) fn response_finished(&self, shutdown_requested: bool) {
        if shutdown_requested && self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            self.inner.shutdown_ready.store(true, Ordering::SeqCst);
        }
        self.signal_progress();
    }

    pub(crate) fn rpc_latency_method(request: &eliot_plugin::RpcRequest) -> Option<&'static str> {
        let method = registered_method(&request.method)?.name;
        match method {
            "swarm.wait" | "events.subscribe" | "inject.wait" | "turn.preview.watch" => None,
            "child.run"
                if <eliot_core::api::ChildRunRequest as serde::Deserialize>::deserialize(
                    &request.params["_payload"],
                )
                .is_ok_and(|request| request.effective_wait_ms() > 0) =>
            {
                None
            }
            "mail.inbox"
                if request.params["_payload"]["wait_ms"]
                    .as_u64()
                    .is_some_and(|wait| wait > 0) =>
            {
                None
            }
            _ => Some(method),
        }
    }

    pub(crate) fn record_rpc_latency(
        &self,
        method: &'static str,
        duration: Duration,
        store_wait: Duration,
    ) {
        self.inner
            .rpc_latencies
            .record(method, duration, store_wait);
    }

    pub(crate) async fn request_force(&self) {
        self.inner.plugin_host.close_discovery_admission();
        let _store = self.inner.store.lock().await;
        let _run_workers = self.inner.run_workers.lock_recover();
        self.inner.mode.store(MODE_FORCE, Ordering::SeqCst);
        self.inner.workspaces.close_startup_admission();
        self.inner.plugin_host.close_startup_admission();
        self.inner.run_cancellation.send_replace(true);
        self.inner.shutdown_ready.store(true, Ordering::SeqCst);
        drop(_store);
        self.signal_progress();
    }

    pub(crate) fn is_force_requested(&self) -> bool {
        self.inner.mode.load(Ordering::SeqCst) == MODE_FORCE
    }

    pub(crate) fn is_restart_requested(&self) -> bool {
        self.inner.mode.load(Ordering::SeqCst) == MODE_RESTART
    }

    pub(crate) async fn stop_for_restart(&self) {
        #[cfg(target_os = "linux")]
        if std::env::var_os("ELIOT_CONTAINER_SUPERVISOR").is_some()
            && let Some(attempt) = self.inner.plugin_host.planned_restart_attempt()
            && let Err(error) =
                crate::platform::unix::supervisor::commit_update(&self.inner.data_root, &attempt)
                    .await
        {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.container_update_handoff_failed",
                &[],
                Some(&error),
            );
        }
        self.inner.workspaces.stop_all(true).await;
        self.inner.plugin_host.force_all(true).await;
    }

    /// Arm only after the restart receipt commits. An independent thread
    /// can enforce the exit bound even if worker or reply shutdown stalls.
    fn prepare_restart_exit_watchdog(&self) -> Result<std::sync::mpsc::Sender<()>> {
        let (commit, armed) = std::sync::mpsc::channel();
        #[cfg(target_os = "linux")]
        let groups = self.inner.plugin_host.restart_groups();
        std::thread::Builder::new()
            .name("swarm-restart-exit".to_owned())
            .spawn(move || {
                if armed.recv().is_err() {
                    return;
                }
                // Leave time for the update client's independent 120s exit check.
                std::thread::sleep(Duration::from_secs(110));
                #[cfg(target_os = "linux")]
                for group in groups {
                    let _ = crate::platform::unix::terminate_process_group(&group);
                }
                // Windows closes the daemon's kill-on-close Job handles on exit.
                // The sealed Store is reopened only by the replacement process.
                std::process::exit(1);
            })
            .map_err(|error| {
                Error::new(
                    ErrorCode::RestartWatchdog,
                    format!("start restart exit watchdog: {error}"),
                )
            })?;
        Ok(commit)
    }

    pub(crate) async fn should_exit(&self) -> Result<bool> {
        match self.inner.mode.load(Ordering::SeqCst) {
            MODE_FORCE | MODE_RESTART => Ok(self.inner.shutdown_ready.load(Ordering::SeqCst)),
            MODE_DRAIN if self.inner.shutdown_ready.load(Ordering::SeqCst) => {
                // The blocker list already names live Run workers, but the
                // exit gate repeats the cheap registry check explicitly so a
                // worker the bounded receipt omits can never end the drain.
                Ok(self.status_blockers().await?.is_empty()
                    && !self.inference_workers_active()
                    && !self.run_workers_active()
                    && self.inner.cleanup_worker.lock_recover().is_none())
            }
            _ => Ok(false),
        }
    }

    pub(crate) async fn force_owned_processes(&self) {
        self.stop_inference_workers().await;
        let workers = {
            let _store = self.inner.store.lock().await;
            let mut workers = self.inner.run_workers.lock_recover();
            self.inner.mode.fetch_max(MODE_FORCE, Ordering::SeqCst);
            self.inner.workspaces.close_startup_admission();
            self.inner.plugin_host.close_startup_admission();
            self.inner.run_cancellation.send_replace(true);
            workers.drain().collect::<Vec<_>>()
        };
        let deadline = Instant::now() + RUN_WORKER_FORCE_GRACE;
        for (run_id, mut worker) in workers {
            match timeout_at(deadline, &mut worker.task).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    self.settle_run_worker_unknown(&run_id, "script_worker_failed")
                        .await;
                }
                Err(_) => {
                    self.settle_run_worker_unknown(&run_id, "script_force_shutdown_unsettled")
                        .await;
                    let mut active = self.inner.run_workers.lock_recover();
                    if worker.task.is_finished() {
                        drop(active);
                        let _ = worker.task.await;
                    } else {
                        active.insert(run_id, worker);
                    }
                }
            }
        }
        self.inner.workspaces.stop_all(true).await;
        self.inner.plugin_host.force_all(false).await;
        let mut progress = self.progress_receiver();
        let _ = timeout_at(deadline, async {
            while self.inner.cleanup_worker.lock_recover().is_some() {
                progress.changed().await?;
            }
            Ok::<(), tokio::sync::watch::error::RecvError>(())
        })
        .await;
    }
    pub(crate) async fn recover_workspaces(&self) -> Result<()> {
        for id in self.inner.workspaces.recover().await? {
            let linked = {
                let store = self.inner.store.lock().await;
                let Some(command) = store.get_command(&id)? else {
                    continue;
                };
                if command.state != CommandState::Accepted
                    || !is_start_verb(command.verb.as_str())
                    || !store.recoverable_workspace_start(&id)?
                {
                    continue;
                }
                let Some(target) = command.target.as_deref() else {
                    continue;
                };
                let Some(preparation) = store.get_workspace(target)? else {
                    continue;
                };
                if preparation.start_command_id != id
                    || !matches!(
                        preparation.phase,
                        WorkspacePhase::Ready | WorkspacePhase::SetupReady
                    )
                {
                    continue;
                }
                store
                    .get_command(&format!("{id}/send"))?
                    .filter(|linked| {
                        linked.target.as_deref() == Some(target)
                            && linked.generation == Some(preparation.target_generation)
                    })
                    .map(|linked| linked.id)
            };
            self.schedule_command(id, linked);
        }
        self.signal_progress();
        Ok(())
    }

    pub(crate) async fn recover_agent_runtime_sources(&self) -> Result<Vec<eliot_core::Event>> {
        self.inner.plugin_host.recover_agent_journals().await
    }

    pub(crate) async fn recover_accepted_commands(&self) -> Result<()> {
        let mut after = None;
        loop {
            let keys = {
                let store = self.inner.store.lock().await;
                store.recover_accepted_command_keys(after, STATUS_BLOCKER_MAX)?
            };
            if keys.is_empty() {
                self.spawn_cancelled_update_recovery(None);
                return Ok(());
            }
            let mut resumes = Vec::with_capacity(RESTART_RESUME_BATCH_SIZE);
            for (id, created_at, rowid) in keys {
                after = Some((created_at, rowid));
                let admission = {
                    let store = self.inner.store.lock().await;
                    store.recover_accepted_admission(&id)?
                };
                if let Some(admission) = admission
                    && command_needs_worker(&admission.command)
                {
                    if admission.command.verb == "resume" {
                        let target = admission
                            .command
                            .target
                            .clone()
                            .zip(admission.command.generation);
                        self.queue_boot_resume(&mut resumes, &admission, target)
                            .await?;
                    } else {
                        self.schedule_admission(&admission);
                    }
                }
            }
            self.wait_restart_resume_workers(resumes).await?;
            tokio::task::yield_now().await;
        }
    }

    /// Reopen eligible retained sessions in bounded, depth-ordered batches.
    /// Wait for each shallower batch before attempting deeper Agents. Store
    /// admission also holds descendants of an unresolved restart Resume.
    pub(crate) async fn recover_restart_agents(&self, on_restart: OnRestart) -> Result<()> {
        if on_restart == OnRestart::Hold {
            return Ok(());
        }
        let mut after = None;
        loop {
            let candidates = {
                let store = self.inner.store.lock().await;
                store.restart_resume_candidates(after.as_ref())?
            };
            let Some(last) = candidates.last() else {
                break;
            };
            after = Some(last.clone());
            let mut workers = Vec::with_capacity(RESTART_RESUME_BATCH_SIZE);
            let mut depth = candidates[0].depth;
            for candidate in candidates {
                if candidate.depth != depth {
                    self.wait_restart_resume_workers(std::mem::take(&mut workers))
                        .await?;
                    depth = candidate.depth;
                }
                self.note_update_boot_request(&candidate.agent, candidate.generation)
                    .await;
                match self.prepare_restart_resume(&candidate).await {
                    Some(admission)
                        if admission.is_new && command_needs_worker(&admission.command) =>
                    {
                        let target = Some((candidate.agent, candidate.generation));
                        self.queue_boot_resume(&mut workers, &admission, target)
                            .await?;
                    }
                    Some(_) | None => {
                        self.note_update_boot_not_dispatched(
                            &candidate.agent,
                            candidate.generation,
                        );
                    }
                }
            }
            self.wait_restart_resume_workers(workers).await?;
            tokio::task::yield_now().await;
        }
        self.signal_progress();
        Ok(())
    }

    async fn queue_boot_resume(
        &self,
        workers: &mut Vec<BootResumeWorker>,
        admission: &Admission,
        target: Option<(String, i64)>,
    ) -> Result<()> {
        let id = admission.command.id.clone();
        let linked = admission
            .linked_command
            .as_ref()
            .map(|command| command.id.clone());
        let task = tokio::spawn(self.clone().process_command(id.clone(), linked));
        workers.push(BootResumeWorker { id, task, target });
        if workers.len() == RESTART_RESUME_BATCH_SIZE {
            self.wait_restart_resume_workers(std::mem::take(workers))
                .await?;
        }
        Ok(())
    }

    /// Keep the boot batch tied to the actual command tasks. A task that
    /// returns without durably settling its command stops further recovery.
    async fn wait_restart_resume_workers(&self, workers: Vec<BootResumeWorker>) -> Result<()> {
        let mut first_error = None;
        for BootResumeWorker { id, task, target } in workers {
            if task.await.is_err() {
                first_error.get_or_insert_with(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "restart Resume command worker ended unexpectedly",
                    )
                });
                continue;
            }
            let result = self.inner.store.lock().await.get_command(&id);
            if let Some((agent, generation)) = target.as_ref()
                && let Ok(Some(command)) = &result
            {
                self.note_update_boot_command(agent, *generation, command);
            }
            match result {
                Ok(Some(command))
                    if matches!(command.state, CommandState::Rejected | CommandState::Failed) =>
                {
                    if let Some((agent, source_generation)) = target
                        && let Some(outcome) = command.outcome
                    {
                        let code = outcome
                            .get("code")
                            .or_else(|| outcome.get("reason"))
                            .and_then(Value::as_str);
                        let message = outcome
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("The native session could not be reopened.");
                        self.report_restart_resume_blocked(
                            &agent,
                            command.generation.unwrap_or(source_generation),
                            code.map_or_else(
                                || Error::new(ErrorCode::ResumeRejected, message),
                                |code| error_from_wire_code(code, message),
                            ),
                        )
                        .await;
                    }
                }
                Ok(Some(command))
                    if command.state.is_terminal() || command.state == CommandState::Unknown => {}
                Ok(_) => {
                    first_error.get_or_insert_with(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "restart Resume command worker ended before settlement",
                        )
                    });
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn prepare_restart_resume(
        &self,
        candidate: &RestartResumeCandidate,
    ) -> Option<Admission> {
        if candidate.interrupted && candidate.undelivered_send_text.is_some() {
            self.report_restart_resume_blocked(
                &candidate.agent,
                candidate.generation,
                Error::new(
                    ErrorCode::BadState,
                    "restart has both an interrupted turn and an undelivered launch input",
                ),
            )
            .await;
            return None;
        }
        let id = ulid::Ulid::generate().to_string();
        let args = if candidate.interrupted {
            match self
                .continuation_brief(
                    &candidate.agent,
                    candidate.generation,
                    candidate.turn_id.as_deref(),
                    &id,
                )
                .await
            {
                Ok(text) => json!({"text": text}),
                Err(error) => {
                    self.report_restart_resume_blocked(
                        &candidate.agent,
                        candidate.generation,
                        error,
                    )
                    .await;
                    return None;
                }
            }
        } else if let Some(text) = candidate.undelivered_send_text.as_deref() {
            json!({"text": text})
        } else {
            json!({})
        };
        let request = SubmitCommand {
            id,
            target: Some(candidate.agent.clone()),
            selector: None,
            verb: "resume".to_owned(),
            args,
            expected_generation: Some(candidate.generation),
            expected_turn_id: None,
            request_id: None,
            probe: false,
            trusted_review_labels: None,
        };
        let prepared = match self.prepare_submission(request, &Principal::Owner).await {
            Ok(prepared) => prepared,
            Err(error) => {
                self.report_restart_resume_blocked(&candidate.agent, candidate.generation, error)
                    .await;
                return None;
            }
        };
        let PreparedSubmission { request, workspace } = prepared;
        if workspace.is_some() {
            let error = Error::new(
                ErrorCode::Unsupported,
                "automatic restart Resume cannot prepare a workspace",
            );
            self.report_restart_resume_blocked(&candidate.agent, candidate.generation, error)
                .await;
            return None;
        }
        let result = {
            let mut store = self.inner.store.lock().await;
            match self.check_command_admission_mode("resume") {
                Err(error) => Err(error),
                Ok(()) => {
                    match store.submit_restart_resume(request, candidate.interrupted, now_ms()) {
                        Ok(admission) => {
                            if !admission.events.is_empty() {
                                self.publish_locked(&admission.events);
                            }
                            Ok(admission)
                        }
                        Err(error) => Err(error),
                    }
                }
            }
        };
        match result {
            Ok(admission) => Some(admission),
            Err(error) => {
                self.report_restart_resume_blocked(&candidate.agent, candidate.generation, error)
                    .await;
                None
            }
        }
    }

    async fn report_restart_resume_blocked(&self, agent: &str, generation: i64, error: Error) {
        let error = self.sanitized_failure(&error, "daemon.restart.resume");
        self.note_update_boot_refusal(agent, generation, &error);
        let policy = self.secret_policy_snapshot();
        let generation_field = generation.to_string();
        let fields = [("agent", agent), ("generation", generation_field.as_str())];
        let message = format!(
            "Automatic resume for {} generation {} was blocked ({}). {}. When resolved, run swarm resume {}.",
            agent,
            generation,
            eliot_core::bound_chars(error.code.as_str(), 128),
            eliot_core::bound_chars(&error.message, 360).trim_end_matches('.'),
            agent
        );
        let data = json!({"message": &message});
        let record: Result<bool> = {
            let mut store = self.inner.store.lock().await;
            (|| {
                let Some(current) = store.get_agent(agent)? else {
                    return Ok(false);
                };
                if current.generation != generation
                    || !current.is_terminal()
                    || current.archived
                    || store.restart_resume_blocked(agent, generation)?.as_ref() == Some(&data)
                {
                    return Ok(false);
                }
                let event = store.commit_observe_event(
                    Some(agent),
                    Some(generation),
                    "agent.restart_resume_blocked",
                    data,
                    now_ms(),
                )?;
                self.publish_locked(&[event]);
                Ok(true)
            })()
        };
        match record {
            Ok(false) => return,
            Ok(true) => crate::logging::record(
                &policy,
                "daemon.restart_resume_skipped",
                &fields,
                Some(&error),
            ),
            Err(record_error) => crate::logging::record(
                &policy,
                "daemon.restart_resume_record_failed",
                &fields,
                Some(&record_error),
            ),
        }
        if let Err(error) = self.report_daemon_attention(message).await {
            crate::logging::record(
                &policy,
                "daemon.attention_delivery_failed",
                &fields,
                Some(&error),
            );
        }
    }

    pub(crate) fn note_workspace_recovery_failure(&self, code: &str) {
        *self.inner.workspace_recovery_error.lock_recover() = Some(code.to_owned());
        self.signal_progress();
    }

    pub(crate) fn note_worker_task_starting(&self, name: &str) {
        self.update_worker_task(name, WorkerTaskHealth::Starting, None);
    }

    pub(crate) fn note_worker_task_running(&self, name: &str) {
        self.update_worker_task(name, WorkerTaskHealth::Running, None);
    }

    pub(crate) fn note_worker_task_failed(
        &self,
        name: &str,
        failure_code: String,
        cause: String,
        restart_count: u32,
    ) {
        self.update_worker_task(
            name,
            WorkerTaskHealth::Failed,
            Some((failure_code, cause, restart_count)),
        );
    }

    pub(crate) fn note_worker_task_stopped(&self, name: &str) {
        self.update_worker_task(name, WorkerTaskHealth::Stopped, None);
    }

    fn update_worker_task(
        &self,
        name: &str,
        health: WorkerTaskHealth,
        failure: Option<(String, String, u32)>,
    ) {
        let mut tasks = self.inner.worker_tasks.lock_recover();
        let index = tasks.iter().position(|task| task.name == name);
        let registration_missing = index.is_none();
        if registration_missing {
            if tasks.len() >= eliot_core::api::DaemonStatusResponse::MAX_AUTOMATION_TASKS {
                drop(tasks);
                if health == WorkerTaskHealth::Starting {
                    self.log_worker_registration_missing(name);
                }
                return;
            }
            tasks.push(WorkerTaskStatus {
                name: name.to_owned(),
                health,
                registration_missing: true,
                failure_code: None,
                last_failure: None,
                restart_count: 0,
            });
        }
        let index = index.unwrap_or(tasks.len() - 1);
        let task = &mut tasks[index];
        task.health = health;
        task.failure_code = None;
        if let Some((code, cause, restart_count)) = failure {
            task.failure_code = Some(code);
            task.last_failure = Some(cause);
            task.restart_count = restart_count;
        }
        drop(tasks);
        if registration_missing {
            self.log_worker_registration_missing(name);
        }
        self.signal_progress();
    }

    fn log_worker_registration_missing(&self, name: &str) {
        if !self
            .inner
            .worker_registration_missing_logged
            .lock_recover()
            .insert(name.to_owned())
        {
            return;
        }
        crate::logging::record(
            &self.secret_policy_snapshot(),
            "daemon.worker_status_unregistered",
            &[("worker", name)],
            None,
        );
    }

    pub(crate) fn note_events(&self, events: &[Event]) {
        self.note_unknown(events);
        self.signal_progress();
    }

    pub(crate) async fn report_acl_repairs(
        &self,
        policy: &SecretPolicy,
        removed: Vec<crate::platform::ForeignDataDirAce>,
    ) -> bool {
        self.inner
            .acl_notices
            .report(&self.inner.store, &self.inner.bus, policy, removed)
            .await
    }

    fn signal_progress(&self) {
        self.inner.progress.send_modify(|value| {
            *value = value.wrapping_add(1);
        });
    }

    /// Route a committed refusal for native requests whose reply cannot carry
    /// text. The synchronous request intake already holds the tool and blocks
    /// approval. Only this live receipt drives the ordinary deny and context.
    pub(crate) async fn deliver_project_guard(&self, event: &Event) -> Result<()> {
        use eliot_core::{
            InjectArgs,
            requests::{ApprovalArgs, ApprovalDecision, ApprovalRequest},
        };

        if event.kind != "request.opened" || event.source != "stream" {
            return Ok(());
        }
        let Some(subject) = &event.subject else {
            return Ok(());
        };
        let Some(point) = HarnessCapabilities::of(&subject.harness).guard_refusal_point else {
            return Ok(());
        };
        let details = &event.data["details"];
        if details.get("guard_refusal").is_none() {
            return Ok(());
        }
        let approval: ApprovalRequest = serde_json::from_value(details.clone()).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "guarded approval details are invalid",
            )
        })?;
        let Some(message) = approval.guard_refusal else {
            return Ok(());
        };
        let Some(agent) = &event.agent else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "guarded request has no Agent",
            ));
        };
        let Some(generation) = event.generation else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "guarded request has no generation",
            ));
        };
        let turn_id = required_text(&event.data, "turn_id")?.to_owned();
        let request_id = required_text(&event.data, "request_id")?.to_owned();
        let mut approvals = approval
            .choices
            .into_iter()
            .filter(|choice| choice.decision == ApprovalDecision::Deny);
        let first = approvals.next().ok_or_else(|| {
            Error::new(
                ErrorCode::Unsupported,
                "guarded request offers no refusal option",
            )
        })?;
        let choice_id = if let Some(message) =
            HarnessCapabilities::of(&subject.harness).guard_refusal_choice_error
        {
            if approvals.next().is_some() {
                return Err(Error::new(ErrorCode::Unsupported, message));
            }
            Some(first.id)
        } else {
            None
        };
        let mut deny = SubmitCommand::new(ulid::Ulid::generate().to_string(), "deny");
        deny.target = Some(agent.clone());
        deny.expected_generation = Some(generation);
        deny.expected_turn_id = Some(turn_id.clone());
        deny.request_id = Some(request_id);
        deny.args = serde_json::to_value(ApprovalArgs {
            choice_id,
            feedback: None,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "guard reply could not be encoded"))?;
        self.submit(&json!(deny), &Principal::Owner, "command.submit")
            .await?;

        let mut inject = SubmitCommand::new(ulid::Ulid::generate().to_string(), "inject");
        inject.target = Some(agent.clone());
        inject.expected_generation = Some(generation);
        inject.expected_turn_id = Some(turn_id);
        inject.args = json!(InjectArgs {
            text: message,
            point,
            expires_at_ms: Some(now_ms().saturating_add(60_000)),
        });
        self.submit(&json!(inject), &Principal::Owner, "command.submit")
            .await?;
        Ok(())
    }

    async fn submit(
        &self,
        params: &Value,
        principal: &Principal,
        _method: &'static str,
    ) -> Result<Value> {
        self.submit_bound(params, principal, SubmissionContext::default())
            .await
    }

    /// Mark a refused submission as an admission preflight refusal only when
    /// the Store proves no command exists under the caller's exact ID.
    async fn mark_admission_preflight(&self, params: &Value, error: Error) -> Error {
        let Some(id) = params
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| ulid::Ulid::from_string(id).is_ok())
        else {
            return error;
        };
        let admitted = !matches!(self.inner.store.lock().await.get_command(id), Ok(None));
        if admitted {
            error
        } else {
            eliot_core::AdmissionRefusal::at_preflight(error)
        }
    }

    async fn submit_bound(
        &self,
        params: &Value,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        let request = eliot_core::api::discovery::decode_params(params.clone())?;
        self.submit_decoded(request, principal, context).await
    }

    async fn submit_decoded(
        &self,
        mut request: CommandSubmitRequest,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        if let Some(scope) = request.task_configure_scope()? {
            require_owner(principal)?;
            self.reject_secret_command_args(&request)?;
            let effort = {
                let store = self.inner.store.lock().await;
                if let Some(value) = store.task_configure_replay(&request)? {
                    return Ok(json!(value));
                }
                self.check_command_admission_mode("configure")?;
                store.task_configure_effort(&scope, &request)?
            };
            self.inner
                .plugin_host
                .check_task_effort(&scope, &effort)
                .await?;
            let change = {
                let mut store = self.inner.store.lock().await;
                owner_inbox::check_binding(&store)?;
                self.check_command_admission_mode("configure")?;
                let change = store.apply_task_config(&scope, &request, &effort, now_ms())?;
                self.publish_locked(&change.events);
                change
            };
            return Ok(json!(change.value));
        }
        if matches!(principal, Principal::RemoteManager(_))
            && (!matches!(request.verb.as_str(), "send" | "interrupt" | "stop")
                || request.selector.is_some()
                || request.probe)
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote managers may send, interrupt, or stop one Agent",
            ));
        }
        if request.verb == "git.integrate" {
            return self.submit_git_integrate(request, principal, context).await;
        }
        if request.verb == "git.fetch" {
            return self.submit_git_fetch(request, principal, context).await;
        }
        let remote = context.remote;
        // The internal attention verb is admitted only through
        // `submit_attention_event`; the public path never carries it.
        if request.verb == "attention.emit" {
            return Err(Error::new(
                ErrorCode::Invalid,
                "attention.emit is reserved for the internal attention producer",
            ));
        }

        if let Some(flag) = request.args.get("owner_override") {
            require_owner(principal)?;
            if flag != &Value::Bool(true) || request.verb != "launch" {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "owner_override is an explicit Owner launch flag",
                ));
            }
        }
        authorize_command(principal, &mut request)?;
        self.authorize_submission_scope(&mut request, principal)
            .await?;
        let task_intake = request.verb == "launch"
            && matches!(principal, Principal::Owner)
            && request.args["task_intake"] == true;
        if request.verb == "launch"
            && let Some(args) = request.args.as_object_mut()
        {
            args.remove("task_intake");
        }
        let replay_request = request.clone();
        match self
            .replay_command_submission(&mut request, principal, remote)
            .await
        {
            Ok(Some(result)) => return Ok(result),
            Ok(None) => {}
            Err(error) if task_intake && error.code == ErrorCode::IdConflict => {
                let receipt = self
                    .inner
                    .store
                    .lock()
                    .await
                    .launch_task_receipt(&replay_request)?;
                return receipt.map(task_launch_submit_result).ok_or(error);
            }
            Err(error) => return Err(error),
        }
        if task_intake
            && let Some(receipt) = self.admit_managed_goal_launch(&replay_request).await?
        {
            return Ok(task_launch_submit_result(receipt));
        }
        let (submission, workspace) = match async {
            if is_user_event_verb(&request.verb) {
                request.validate_no_agent_bindings(
                    "notify/emit must be targetless and have no Agent or request bindings",
                )?;
                let submission = CommandSubmission::user_event(request)?;
                self.check_command_admission_mode(&submission.request().verb)?;
                self.reject_secret_command_args(submission.request())?;
                Ok((submission, None))
            } else if request.verb == "resume"
                && request
                    .args
                    .get(eliot_core::CONTINUE_FROM_STOP_ARG)
                    .is_some()
            {
                require_owner(principal)?;
                self.check_command_admission_mode("resume")?;
                self.reject_secret_command_args(&request)?;
                let agent = request.target.as_deref().ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "continuation Resume requires an Agent target",
                    )
                })?;
                let generation = request.expected_generation.ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "continuation Resume requires an exact generation",
                    )
                })?;
                let stop = eliot_core::ResumeContinuationArgs::read(&request.args)?;
                let turn = self.inner.store.lock().await.continuation_stop_turn(
                    agent,
                    generation,
                    stop.continue_from_stop,
                )?;
                let text = self
                    .continuation_brief(agent, generation, Some(&turn), &request.id)
                    .await?;
                Ok((CommandSubmission::resume_continuation(request, text)?, None))
            } else {
                let PreparedSubmission { request, workspace } = self
                    .prepare_submission_with_routing(
                        request,
                        principal,
                        false,
                        if context.direct_command_rpc {
                            SubmissionScope::DirectRpc
                        } else {
                            SubmissionScope::Verified
                        },
                        routing::LaunchRouting::default(),
                        false,
                    )
                    .await?;
                Ok((request.into(), workspace))
            }
        }
        .await
        {
            Ok(prepared) => prepared,
            Err(error) => {
                let mut retry = replay_request.clone();
                if let Some(result) = self
                    .replay_command_submission(&mut retry, principal, remote)
                    .await?
                {
                    return Ok(result);
                }
                return Err(error);
            }
        };
        let direct_launch = submission.request().verb == "launch"
            && submission.request().args["owner_override"] != true;
        let submitted = if direct_launch {
            self.arbitrate_direct_launch(principal, submission, workspace, context)
                .await
        } else {
            let mut store = self.inner.store.lock().await;
            let principal = principal_name(principal);
            let submitted =
                self.admit_submission(&mut store, &principal, submission, workspace, context);
            match submitted {
                Ok(admission) => {
                    if !admission.events.is_empty() {
                        self.publish_locked(&admission.events);
                    }
                    Ok(admission)
                }
                Err(error) => Err(error),
            }
        };
        let admission = match submitted {
            Ok(admission) => admission,
            Err(error) => {
                let mut retry = replay_request;
                if let Some(result) = self
                    .replay_command_submission(&mut retry, principal, remote)
                    .await?
                {
                    return Ok(result);
                }
                return Err(error);
            }
        };
        self.note_unknown_command(&admission.command);

        if !direct_launch && admission.is_new && command_needs_worker(&admission.command) {
            self.schedule_admission(&admission);
        }
        self.signal_progress();
        crate::logging::record_debug(
            &self.secret_policy_snapshot(),
            "command.admitted",
            &[
                ("command_id", &admission.command.id),
                ("verb", &admission.command.verb),
            ],
            &[],
        );
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "command admission result could not be encoded",
            )
        })
    }

    // Caller holds the writer used by shutdown to change mode. Retained reads
    // precede both the shutdown gate and Store's writer-health check, including
    // when an identical admission won during asynchronous preparation.
    fn admit_prepared_submission(
        &self,
        store: &mut eliot_store::Store,
        principal: &str,
        prepared: PreparedSubmission,
        context: SubmissionContext<'_>,
    ) -> Result<Admission> {
        let PreparedSubmission { request, workspace } = prepared;
        self.admit_submission(store, principal, request.into(), workspace, context)
    }

    fn admit_submission(
        &self,
        store: &mut eliot_store::Store,
        principal: &str,
        submission: CommandSubmission,
        workspace: Option<WorkspacePreparationInput>,
        context: SubmissionContext<'_>,
    ) -> Result<Admission> {
        let request = submission.request();
        if let Some(admission) =
            store.replay_command_submission(principal, request, context.remote)?
        {
            return Ok(admission);
        }
        owner_inbox::check_binding(store)?;
        // The direct RPC exemption must survive asynchronous preparation.
        // The writer keeps the selected lease fixed through admission.
        let restart_id = context
            .direct_command_rpc
            .then(|| self.restart_send_preparation(&request.verb))
            .flatten();
        if restart_id.is_none() {
            self.check_command_admission_mode(&request.verb)?;
        }
        if let Some(preparation) = request.args.get(eliot_core::UPDATE_STOP_PREPARATION_ARG)
            && !(context.direct_command_rpc
                && principal == "owner"
                && context.remote.is_none()
                && request.verb == "stop"
                && request.args["force"] == false
                && request.args[eliot_core::UPDATE_STOP_RESUME_ARG]
                    .as_str()
                    .is_some_and(|id| {
                        id != request.id
                            && ulid::Ulid::from_string(id)
                                .is_ok_and(|parsed| parsed.to_string() == id)
                    })
                && request.target.is_some()
                && request.expected_generation.is_some()
                && request.expected_turn_id.is_some()
                && self.inner.mode.load(Ordering::SeqCst) == MODE_QUIESCE
                && self
                    .inner
                    .restart_lease
                    .lock_recover()
                    .as_ref()
                    .is_some_and(|lease| {
                        preparation.as_str() == Some(lease.id.as_str())
                            && lease.lossless
                            && lease.expires > Instant::now()
                    }))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "an update Stop requires the Owner's open preparation and an exact Agent and turn",
            ));
        }
        if request.verb == "answer" {
            validate_answer_request(store, request)?;
        }
        store.submit_with_context(
            principal,
            submission,
            workspace,
            SubmissionContext {
                restart_send: restart_id.as_deref(),
                ..context
            },
            now_ms(),
        )
    }

    fn check_command_admission_mode(&self, verb: &str) -> Result<()> {
        let mode = self.inner.mode.load(Ordering::SeqCst);
        if verb == "launch" && matches!(mode, MODE_QUIESCE | MODE_RESTART) {
            return Err(update_launch_refusal());
        }
        if matches!(mode, MODE_FORCE | MODE_RESTART) {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down",
            ));
        }
        if self.lossless_quiescing()
            && !matches!(verb, "stop" | "interrupt" | "approve" | "deny" | "answer")
        {
            return Err(Error::new(
                ErrorCode::DaemonUpdateInProgress,
                "daemon is waiting for admitted work to finish before update",
            ));
        }
        if matches!(verb, "launch" | "resume" | "send" | "attach") && mode != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is draining and rejects new launch, resume, send, or attach commands",
            ));
        }
        Ok(())
    }

    fn lossless_quiescing(&self) -> bool {
        self.inner.mode.load(Ordering::SeqCst) == MODE_QUIESCE
            && self
                .inner
                .restart_lease
                .lock_recover()
                .as_ref()
                .is_some_and(|lease| lease.lossless)
    }

    fn restart_send_preparation(&self, verb: &str) -> Option<String> {
        if verb != "send" || self.inner.mode.load(Ordering::SeqCst) != MODE_QUIESCE {
            return None;
        }
        self.inner
            .restart_lease
            .lock_recover()
            .as_ref()
            .filter(|lease| lease.lossless)
            .map(|lease| lease.id.clone())
    }

    async fn replay_command_submission(
        &self,
        request: &mut SubmitCommand,
        principal: &Principal,
        remote: Option<&eliot_core::RemoteCallContext>,
    ) -> Result<Option<Value>> {
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        if [
            sources::RETAINED_SOURCE_SNAPSHOT,
            eliot_store::SEND_SOURCE_BASE_BYTES_ARG,
        ]
        .iter()
        .any(|key| request.args.get(key).is_some())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "source delivery metadata is daemon-owned",
            ));
        }
        // A same-ID retry of a launch or send with `sources` replays the text
        // its first admission delivered, when that text is this request's
        // prompt plus the delivered block.
        if matches!(request.verb.as_str(), "launch" | "send")
            && request.args.get("sources").is_some()
            && let Some(retained) = store.get_command(&request.id)?
            && let Some(stored) = eliot_store::input_before_owner_rules(&retained)
            && sources::is_delivery_of(
                stored,
                request
                    .args
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
            )
        {
            request.args["text"] = json!(stored);
            if let Some(args) = request.args.as_object_mut() {
                args.remove("sources");
            }
        }
        match request.verb.as_str() {
            "launch" => {
                reject_launch_derived_keys(&request.args)?;
                if let Some(retained) = retained_launch_profile(&store, request)? {
                    if request.args.get("chat") == Some(&Value::Bool(true))
                        && request.args.get("workspace").is_none()
                    {
                        if let Some(workspace) = retained.workspace.clone() {
                            request.args["workspace"] = workspace;
                        }
                        request.args["project"] = json!("");
                    }
                    align_retained_workspace_alias(request, retained.workspace.as_ref());
                    install_retained_profile(request, retained)?;
                }
            }
            "attach" => {
                normalize_attach(request)?;
                install_retained_attach_profile(&store, request)?;
            }
            "detach" => Self::hydrate_detach_generation_from_store(&store, request)?,
            "resume" => normalize_resume(request)?,
            _ => {}
        }

        let admission =
            store.replay_command_submission(&principal_name(principal), request, remote)?;
        admission
            .map(|admission| self.retained_command_result(admission))
            .transpose()
    }

    fn retained_command_result(&self, admission: Admission) -> Result<Value> {
        let Admission {
            mut command,
            linked_command,
            ..
        } = admission;
        self.note_unknown_command(&command);
        self.signal_progress();
        self.adjust_command_for_read(&mut command);
        serde_json::to_value(submit_result(&command, linked_command.as_ref())).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "retained command result could not be encoded",
            )
        })
    }

    async fn submit_git_integrate(
        &self,
        mut request: CommandSubmitRequest,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        request.validate()?;
        if request.verb != "git.integrate" {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Git integration requires git.integrate",
            ));
        }
        let definition = eliot_core::api::discovery::decode_params_at::<
            eliot_core::api::GitIntegrateDefinitionArgs,
        >(request.args.clone(), "params.args")?;
        definition.validate()?;
        let timeout_ms =
            crate::automation::git_integrate_timeout_ms(definition.timeout.as_deref())?;
        authorize_command(principal, &mut request)?;
        self.authorize_submission_scope(&mut request, principal)
            .await?;
        if let Some(response) = self
            .retained_git_integrate_submit(principal, &request, timeout_ms)
            .await?
        {
            return Ok(response);
        }
        let prepared = match self
            .prepare_git_integrate_submission(request.clone(), principal, None)
            .await
        {
            Ok(prepared) => prepared,
            Err(error) => {
                if let Some(response) = self
                    .retained_git_integrate_submit(principal, &request, timeout_ms)
                    .await?
                {
                    return Ok(response);
                }
                return Err(error);
            }
        };
        let saved_principal = principal_name(principal);
        let admission = {
            let mut store = self.inner.store.lock().await;
            self.admit_prepared_submission(&mut store, &saved_principal, prepared, context)
                .inspect(|admission| self.publish_locked(&admission.events))
        };
        let admission = match admission {
            Ok(admission) => admission,
            Err(error) => {
                if let Some(response) = self
                    .retained_git_integrate_submit(principal, &request, timeout_ms)
                    .await?
                {
                    return Ok(response);
                }
                return Err(error);
            }
        };
        self.note_unknown_command(&admission.command);
        if admission.is_new {
            self.schedule_command(admission.command.id.clone(), None);
        }
        self.signal_progress();
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "git.integrate admission result could not be encoded",
            )
        })
    }

    async fn retained_git_integrate_submit(
        &self,
        principal: &Principal,
        request: &CommandSubmitRequest,
        timeout_ms: i64,
    ) -> Result<Option<Value>> {
        let admission = self
            .inner
            .store
            .lock()
            .await
            .replay_git_integrate_submission(&principal_name(principal), request, timeout_ms)?;
        let Some(admission) = admission else {
            return Ok(None);
        };
        self.note_unknown(&admission.events);
        self.note_unknown_command(&admission.command);
        self.signal_progress();
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map(Some)
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "retained git.integrate result could not be encoded",
            )
        })
    }

    async fn prepare_git_integrate_submission(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        expected_registration: Option<&ProjectRegistrationView>,
    ) -> Result<PreparedSubmission> {
        if request.verb != "git.integrate"
            || request.selector.is_some()
            || request.has_agent_bindings()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "git.integrate must be targetless and have no Agent command bindings",
            ));
        }
        authorize_command(principal, &mut request)?;
        if contains_known_secret(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "git.integrate request contains a known credential",
            ));
        }
        let definition = eliot_core::api::discovery::decode_params_at::<
            eliot_core::api::GitIntegrateDefinitionArgs,
        >(request.args.clone(), "params.args")?;
        definition.validate()?;
        let timeout_ms =
            crate::automation::git_integrate_timeout_ms(definition.timeout.as_deref())?;
        let caller = match principal {
            Principal::Owner => None,
            Principal::ProjectRule {
                registration: saved,
            } => {
                if definition.repository != saved.id
                    || expected_registration.is_some_and(|expected| expected != saved.as_ref())
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "project git.integrate repository differs from its saved principal",
                    ));
                }
                let registration = self
                    .inner
                    .store
                    .lock()
                    .await
                    .get_project_registration("owner", &saved.id)?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "project registration was removed")
                    })?;
                if registration != **saved {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "project git.integrate registration changed before preparation",
                    ));
                }
                None
            }
            Principal::Agent { id, generation } => {
                let (agent, registration) = {
                    let store = self.inner.store.lock().await;
                    let agent = store.get_agent(id)?.ok_or_else(|| {
                        Error::new(ErrorCode::StaleGeneration, "manager Agent is absent")
                    })?;
                    let registration = store
                        .get_project_registration("owner", &definition.repository)?
                        .ok_or_else(|| {
                            Error::new(
                                ErrorCode::NotAllowed,
                                "git.integrate repository is not registered",
                            )
                        })?;
                    (agent, registration)
                };
                if agent.generation != *generation
                    || agent.is_terminal()
                    || agent.observe_only
                    || !matches!(
                        agent.control,
                        eliot_core::AgentControl::Tree | eliot_core::AgentControl::Project
                    )
                    || expected_registration.is_some_and(|expected| expected != &registration)
                    || !registration
                        .actions
                        .iter()
                        .any(|action| action == "git.integrate")
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "git.integrate requires a current manager in its approved registered project",
                    ));
                }
                let retained_workspace = agent.workspace.as_deref().ok_or_else(|| {
                    Error::new(ErrorCode::NotAllowed, "manager has no retained workspace")
                })?;
                let (canonical, common_dir) = crate::workspace_git::WorkspaceGit::new()?
                    .repository_identity(retained_workspace)
                    .await?;
                if canonical != retained_workspace || common_dir != registration.repo_common_dir {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "manager workspace is outside the registered Git repository",
                    ));
                }
                if let Some(target) = &definition.fast_forward_to
                    && agent.branch.as_deref() != Some(target.as_str())
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "git.integrate fast-forward target must be the manager's own branch",
                    ));
                }
                Some(eliot_core::api::GitIntegrateCaller {
                    agent: id.clone(),
                    generation: *generation,
                    workspace: retained_workspace.to_owned(),
                    project_scope: agent.project_scope().to_owned(),
                    control: agent.control,
                })
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "git.integrate requires Owner, project-rule, or manager authority",
                ));
            }
        };
        self.check_command_admission_mode(&request.verb)?;
        let registration = match principal {
            Principal::Owner => self
                .inner
                .store
                .lock()
                .await
                .get_project_registration("owner", &definition.repository)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "Git integration repository is not registered",
                    )
                })?,
            Principal::ProjectRule { registration } => registration.as_ref().clone(),
            Principal::Agent { .. } => self
                .inner
                .store
                .lock()
                .await
                .get_project_registration("owner", &definition.repository)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotAllowed,
                        "git.integrate repository was removed",
                    )
                })?,
            _ => unreachable!(),
        };
        if expected_registration.is_some_and(|expected| expected != &registration) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.integrate registration differs from its saved project principal",
            ));
        }
        registration.validate()?;
        crate::automation::verify_project_registration(&self.inner.data_root, &registration)
            .await?;
        self.reconcile_git_integrations(Some(&registration.repo_common_dir))
            .await?;
        let frozen =
            crate::git_integration::freeze(&registration, &definition, caller, timeout_ms).await?;
        request.args = serde_json::to_value(frozen).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "frozen git.integrate intent cannot be encoded",
            )
        })?;
        self.prepare_submission_after_authorization(request, principal, true, false)
            .await
    }
    async fn submit_git_fetch(
        &self,
        request: CommandSubmitRequest,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        request.validate()?;
        let definition = eliot_core::api::discovery::decode_params_at::<GitFetchDefinitionArgs>(
            request.args.clone(),
            "params.args",
        )?;
        definition.validate()?;
        let timeout_ms = crate::automation::git_fetch_timeout_ms(definition.timeout.as_deref())?;

        if let Some(response) = self
            .retained_git_fetch_submit(principal, &request, timeout_ms)
            .await?
        {
            return Ok(response);
        }

        let prepared = match self
            .prepare_git_fetch_submission(request.clone(), principal, None)
            .await
        {
            Ok(prepared) => prepared,
            Err(error) => {
                if let Some(response) = self
                    .retained_git_fetch_submit(principal, &request, timeout_ms)
                    .await?
                {
                    return Ok(response);
                }
                return Err(error);
            }
        };
        let principal_name = principal_name(principal);
        let admission = {
            let mut store = self.inner.store.lock().await;
            let result =
                self.admit_prepared_submission(&mut store, &principal_name, prepared, context);
            match result {
                Ok(admission) => {
                    self.publish_locked(&admission.events);
                    Ok(admission)
                }
                Err(error) => Err(error),
            }
        };
        let admission = match admission {
            Ok(admission) => admission,
            Err(error) => {
                if let Some(response) = self
                    .retained_git_fetch_submit(principal, &request, timeout_ms)
                    .await?
                {
                    return Ok(response);
                }
                return Err(error);
            }
        };
        self.note_unknown_command(&admission.command);
        if admission.is_new {
            self.schedule_command(admission.command.id.clone(), None);
        }
        self.signal_progress();
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "git.fetch admission result could not be encoded",
            )
        })
    }

    /// Submit one internal attention event command (verb `attention.emit`).
    /// Only the attention producer calls this; the public `submit` path
    /// rejects the verb so a public emit can never acquire the bound commit.
    pub(crate) async fn submit_attention_event(&self, params: &Value) -> Result<Value> {
        let mut request: CommandSubmitRequest =
            eliot_core::api::discovery::decode_params(params.clone())?;
        if request.verb != "attention.emit" {
            return Err(Error::new(
                ErrorCode::Invalid,
                "attention submission requires the attention.emit verb",
            ));
        }
        authorize_command(&Principal::Owner, &mut request)?;
        self.authorize_submission_scope(&mut request, &Principal::Owner)
            .await?;
        let prepared = self
            .prepare_submission_after_authorization(request, &Principal::Owner, false, true)
            .await?;
        let submitted = {
            let mut store = self.inner.store.lock().await;
            let submitted = self.admit_prepared_submission(
                &mut store,
                &principal_name(&Principal::Owner),
                prepared,
                SubmissionContext::default(),
            );
            match submitted {
                Ok(admission) => {
                    if !admission.events.is_empty() {
                        self.publish_locked(&admission.events);
                    }
                    Ok(admission)
                }
                Err(error) => Err(error),
            }
        };
        let admission = submitted?;
        self.note_unknown_command(&admission.command);
        if admission.is_new && command_needs_worker(&admission.command) {
            self.schedule_admission(&admission);
        }
        self.signal_progress();
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "command admission result could not be encoded",
            )
        })
    }

    async fn retained_git_fetch_submit(
        &self,
        principal: &Principal,
        request: &CommandSubmitRequest,
        timeout_ms: i64,
    ) -> Result<Option<Value>> {
        let admission = self.inner.store.lock().await.replay_git_fetch_submission(
            &principal_name(principal),
            request,
            timeout_ms,
        )?;
        let Some(admission) = admission else {
            return Ok(None);
        };
        self.note_unknown(&admission.events);
        self.note_unknown_command(&admission.command);
        self.signal_progress();
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map(Some)
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "retained git.fetch result could not be encoded",
            )
        })
    }

    pub(crate) async fn issue_run_credential(
        &self,
        command: &Command,
    ) -> Result<(RunCredentialGuard, SavedRunPrincipal)> {
        if command.verb != "run"
            || command.state != CommandState::Dispatched
            || command.target.is_some()
            || command.generation.is_some()
            || command.request_id.is_some()
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "Run credentials require a dispatched targetless run command",
            ));
        }
        let saved_principal = if let Some(project_id) = command.principal.strip_prefix("project:") {
            if project_id.trim().is_empty() {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "stored Run principal is invalid",
                ));
            }
            let registration = self
                .inner
                .store
                .lock()
                .await
                .get_project_registration("owner", project_id)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotAllowed, "Run project registration is absent")
                })?;
            if registration.id != project_id {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Run project scope changed",
                ));
            }
            registration.validate()?;
            SavedRunPrincipal::ProjectRule {
                registration: Box::new(registration),
            }
        } else if command.principal == "owner" {
            SavedRunPrincipal::Owner
        } else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "stored Run principal is unsupported",
            ));
        };
        let guard = self
            .inner
            .run_credentials
            .issue(command.id.clone(), saved_principal.clone())?;
        Ok((guard, saved_principal))
    }

    async fn prepare_git_fetch_submission(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        expected_registration: Option<&ProjectRegistrationView>,
    ) -> Result<PreparedSubmission> {
        if request.verb != "git.fetch" || request.has_agent_bindings() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "git.fetch must be targetless and have no Agent or request bindings",
            ));
        }
        authorize_command(principal, &mut request)?;
        if contains_known_secret(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "git.fetch request contains a known credential",
            ));
        }
        let definition = eliot_core::api::discovery::decode_params_at::<GitFetchDefinitionArgs>(
            request.args.clone(),
            "params.args",
        )?;
        definition.validate()?;
        let timeout_ms = crate::automation::git_fetch_timeout_ms(definition.timeout.as_deref())?;
        let _binding_args = definition.binding_args(timeout_ms)?;
        self.check_command_admission_mode(&request.verb)?;

        let registration = match principal {
            Principal::Owner => self
                .inner
                .store
                .lock()
                .await
                .get_project_registration("owner", &definition.repository)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "Git fetch repository is not registered",
                    )
                })?,
            Principal::ProjectRule {
                registration: saved,
            } => {
                let saved = saved.as_ref();
                if definition.repository != saved.id {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "project git.fetch repository differs from its saved principal",
                    ));
                }
                if expected_registration.is_some_and(|expected| expected != saved) {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "project git.fetch registration differs from its saved principal",
                    ));
                }
                let current = self
                    .inner
                    .store
                    .lock()
                    .await
                    .get_project_registration("owner", &saved.id)?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "project registration was removed")
                    })?;
                if current != *saved {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "project registration changed before git.fetch preparation",
                    ));
                }
                saved.clone()
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "git.fetch requires the Owner or saved project principal",
                ));
            }
        };
        if expected_registration.is_some_and(|expected| expected != &registration) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.fetch registration changed before preparation",
            ));
        }
        let frozen =
            crate::git_actions::prepare_fetch(&self.inner.data_root, &registration, &definition)
                .await?;
        request.args = serde_json::to_value(frozen).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "frozen git.fetch intent could not be encoded",
            )
        })?;
        self.prepare_submission_after_authorization(request, principal, true, false)
            .await
    }

    async fn prepare_git_publish_submission(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        expected_registration: Option<&ProjectRegistrationView>,
    ) -> Result<PreparedSubmission> {
        if request.verb != "git.publish" || request.has_agent_bindings() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "git.publish must be a targetless project-check action",
            ));
        }
        authorize_command(principal, &mut request)?;
        if contains_known_secret(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "git.publish request contains a known credential",
            ));
        }
        let trigger: GitPublishTrigger =
            eliot_core::api::discovery::decode_params_at(request.args.clone(), "params.args")?;
        trigger.validate()?;
        let Principal::ProjectRule {
            registration: saved,
        } = principal
        else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.publish requires a project rule principal",
            ));
        };
        if trigger.repository != saved.id
            || expected_registration.is_some_and(|expected| expected != saved.as_ref())
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.publish project differs from its saved rule principal",
            ));
        }
        let (registration, agent, workspace, event) = self
            .load_git_publish_facts(
                &trigger.repository,
                &trigger.agent,
                trigger.source_event_seq,
                "git.publish Agent is no longer retained",
            )
            .await?;
        if &registration != saved.as_ref()
            || expected_registration.is_some_and(|expected| expected != &registration)
            || event.kind != "project.check.passed"
            || event.agent.as_deref() != Some(trigger.agent.as_str())
            || event.generation != Some(trigger.generation)
            || event
                .subject
                .as_ref()
                .and_then(|subject| subject.workspace.as_deref())
                != Some(trigger.workspace.as_str())
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.publish no longer matches its successful project check event",
            ));
        }
        Self::verify_git_publish_check(event.data, &trigger.check)?;
        let frozen: FrozenGitPublish =
            crate::publication::freeze(&registration, &agent, &workspace, trigger).await?;
        request.args = serde_json::to_value(frozen).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "frozen git.publish intent cannot be encoded",
            )
        })?;
        self.prepare_submission_after_authorization(request, principal, true, false)
            .await
    }

    pub(crate) async fn verify_git_publish_state(&self, frozen: &FrozenGitPublish) -> Result<()> {
        frozen.validate()?;
        let (registration, agent, workspace, event) = self
            .load_git_publish_facts(
                &frozen.repository,
                &frozen.agent,
                frozen.source_event_seq,
                "git.publish Agent is not retained",
            )
            .await?;
        if !frozen.matches_registration(&registration)
            || !registration
                .actions
                .iter()
                .any(|action| action == "git.publish")
            || !frozen.matches_managed_workspace(&registration, &agent, &workspace)
            || event.kind != "project.check.passed"
            || event.agent.as_deref() != Some(frozen.agent.as_str())
            || event.generation != Some(frozen.generation)
            || event
                .subject
                .as_ref()
                .and_then(|subject| subject.workspace.as_deref())
                != Some(frozen.workspace.as_str())
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.publish project-check state changed before its effect",
            ));
        }
        Self::verify_git_publish_check(event.data, &frozen.check)
    }

    async fn load_git_publish_facts(
        &self,
        repository: &str,
        agent: &str,
        event_seq: i64,
        missing_agent: &str,
    ) -> Result<(ProjectRegistrationView, Agent, WorkspacePreparation, Event)> {
        let store = self.inner.store.lock().await;
        let registration = store
            .get_project_registration("owner", repository)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "git.publish project is not registered",
                )
            })?;
        let agent_record = store
            .get_agent(agent)?
            .ok_or_else(|| Error::new(ErrorCode::NotAllowed, missing_agent))?;
        let workspace = store.get_workspace(agent)?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "git.publish managed workspace is absent",
            )
        })?;
        let event = store
            .read_events(event_seq - 1, 1, Some(event_seq))?
            .pop()
            .filter(|event| event.seq == event_seq)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "git.publish check event is not retained",
                )
            })?;
        Ok((registration, agent_record, workspace, event))
    }

    fn verify_git_publish_check(data: Value, expected: &ProjectCheckPassed) -> Result<()> {
        let check: ProjectCheckPassed = serde_json::from_value(data).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "project check event data is invalid",
            )
        })?;
        if &check != expected {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.publish check evidence differs from its retained event",
            ));
        }
        Ok(())
    }

    pub(crate) async fn prepare_owner_submission(
        &self,
        mut request: SubmitCommand,
    ) -> Result<PreparedSubmission> {
        if request.verb == "git.integrate" {
            return self
                .prepare_git_integrate_submission(request, &Principal::Owner, None)
                .await;
        }
        if request.verb == "git.fetch" {
            return self
                .prepare_git_fetch_submission(request, &Principal::Owner, None)
                .await;
        }
        validate_rule_launch_action(&request, None)?;
        validate_rule_resume_action(&request, None)?;
        authorize_command(&Principal::Owner, &mut request)?;
        let prepared = self
            .prepare_submission_with_routing(
                request,
                &Principal::Owner,
                false,
                SubmissionScope::Verify,
                routing::LaunchRouting {
                    owner_automation: true,
                    ..Default::default()
                },
                false,
            )
            .await?;
        validate_rule_launch_preparation(&prepared)?;
        validate_rule_resume_preparation(&prepared, None)?;
        Ok(prepared)
    }

    /// Prepare a targetless global rule Run under the current Owner Run grant.
    /// Ordinary Owner command submission still rejects Run in `authorize_command`.
    pub(crate) async fn prepare_owner_rule_run_submission(
        &self,
        mut request: SubmitCommand,
        context: FrozenScriptContext,
    ) -> Result<PreparedSubmission> {
        if request.verb != "run" || !request.id.is_empty() || request.has_agent_bindings() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Owner event Run must be targetless and unbound",
            ));
        }
        let definition: RunDefinitionArgs =
            eliot_core::api::discovery::decode_params_at(request.args.clone(), "params.args")?;
        let automation = crate::config::load_automation_config(&self.inner.data_root)?;
        let policy = self.secret_policy_snapshot();
        let frozen = crate::scripts::freeze::freeze_global_run(
            definition,
            &automation.run,
            &self.inner.data_root,
            context,
            policy.as_ref(),
        )?;
        request.args = serde_json::to_value(frozen).map_err(|_| {
            Error::new(ErrorCode::Internal, "frozen Owner Run could not be encoded")
        })?;
        self.prepare_submission_after_authorization(request, &Principal::Owner, false, false)
            .await
    }

    /// Freeze a timer Run under its live Owner or project grant before admission.
    pub(crate) async fn prepare_timer_rule_run_submission(
        &self,
        mut request: SubmitCommand,
        project: Option<&eliot_core::api::ProjectRegistrationView>,
        context: FrozenScriptContext,
    ) -> Result<PreparedSubmission> {
        if request.verb != "run"
            || !request.id.is_empty()
            || request.has_agent_bindings()
            || context.timer().is_none()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "timer Run must be targetless, unbound, and carry timer context",
            ));
        }
        context.validate()?;
        match project {
            Some(registration) => {
                let definition: RunDefinitionArgs = eliot_core::api::discovery::decode_params_at(
                    request.args.clone(),
                    "params.args",
                )?;
                let policy = self.secret_policy_snapshot();
                let frozen = crate::scripts::freeze_project_run(
                    definition,
                    registration,
                    context,
                    policy.as_ref(),
                )?;
                request.args = serde_json::to_value(frozen).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "frozen project Run could not be encoded",
                    )
                })?;
                self.prepare_project_rule_submission(request, registration)
                    .await
            }
            None => {
                self.prepare_owner_rule_run_submission(request, context)
                    .await
            }
        }
    }

    pub(crate) async fn prepare_project_rule_submission(
        &self,
        request: SubmitCommand,
        registration: &ProjectRegistrationView,
    ) -> Result<PreparedSubmission> {
        self.prepare_project_rule_submissions(vec![request], registration)
            .await?
            .pop()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Internal,
                    "project preparation omitted its command",
                )
            })
    }

    pub(crate) async fn prepare_project_rule_submissions(
        &self,
        requests: Vec<SubmitCommand>,
        registration: &ProjectRegistrationView,
    ) -> Result<Vec<PreparedSubmission>> {
        registration.validate()?;
        crate::automation::verify_project_registration(&self.inner.data_root, registration).await?;
        let principal = Principal::ProjectRule {
            registration: Box::new(registration.clone()),
        };
        let mut prepared = Vec::with_capacity(requests.len());
        for request in requests {
            let prepared_request = if request.verb == "git.integrate" {
                self.prepare_git_integrate_submission(request, &principal, Some(registration))
                    .await?
            } else if request.verb == "git.fetch" {
                self.prepare_git_fetch_submission(request, &principal, Some(registration))
                    .await?
            } else if request.verb == "git.publish" {
                self.prepare_git_publish_submission(request, &principal, Some(registration))
                    .await?
            } else {
                self.prepare_submission(request, &principal).await?
            };
            validate_rule_launch_preparation(&prepared_request)?;
            validate_rule_resume_preparation(&prepared_request, Some(registration))?;
            if let (Some(target), Some(generation)) = (
                prepared_request.request.target.as_deref(),
                prepared_request.request.expected_generation,
            ) {
                if prepared_request.request.verb == "resume" {
                    self.verify_project_rule_resume_target(registration, target, generation)
                        .await?;
                } else {
                    self.verify_project_rule_target(registration, target, generation)
                        .await?;
                }
            }
            prepared.push(prepared_request);
        }
        Ok(prepared)
    }

    pub(crate) async fn verify_project_rule_submission_authority(
        &self,
        requests: &[SubmitCommand],
        registration: &ProjectRegistrationView,
    ) -> Result<()> {
        registration.validate()?;
        crate::automation::verify_project_registration(&self.inner.data_root, registration).await?;
        let principal = Principal::ProjectRule {
            registration: Box::new(registration.clone()),
        };
        for request in requests {
            let mut authorized = request.clone();
            authorize_command(&principal, &mut authorized)?;
        }
        Ok(())
    }

    /// Prepare ordinary action payload after catch-up has already preflighted every
    /// project authority and frozen workspace binding in the request.
    pub(crate) async fn prepare_project_rule_submission_after_authority(
        &self,
        request: SubmitCommand,
        registration: &ProjectRegistrationView,
    ) -> Result<PreparedSubmission> {
        if request.verb == "git.integrate" {
            let principal = Principal::ProjectRule {
                registration: Box::new(registration.clone()),
            };
            return self
                .prepare_git_integrate_submission(request, &principal, Some(registration))
                .await;
        }
        if request.verb == "git.fetch" {
            let principal = Principal::ProjectRule {
                registration: Box::new(registration.clone()),
            };
            return self
                .prepare_git_fetch_submission(request, &principal, Some(registration))
                .await;
        }
        if request.verb == "git.publish" {
            let principal = Principal::ProjectRule {
                registration: Box::new(registration.clone()),
            };
            return self
                .prepare_git_publish_submission(request, &principal, Some(registration))
                .await;
        }
        validate_rule_launch_action(&request, Some(registration))?;
        validate_rule_resume_action(&request, Some(registration))?;
        let principal = Principal::ProjectRule {
            registration: Box::new(registration.clone()),
        };
        let prepared = self
            .prepare_submission_after_authorization(request, &principal, true, false)
            .await?;
        validate_rule_launch_preparation(&prepared)?;
        validate_rule_resume_preparation(&prepared, Some(registration))?;
        if prepared.request.verb == "resume"
            && let (Some(target), Some(generation)) = (
                prepared.request.target.as_deref(),
                prepared.request.expected_generation,
            )
        {
            self.verify_project_rule_resume_target(registration, target, generation)
                .await?;
        }
        Ok(prepared)
    }

    async fn verify_project_rule_target(
        &self,
        registration: &ProjectRegistrationView,
        target: &str,
        generation: i64,
    ) -> Result<()> {
        let Some((agent, workspace)) = self
            .project_rule_target_snapshot(target, generation)
            .await?
        else {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "project action generation is stale",
            ));
        };
        self.verify_project_rule_target_workspace(
            registration,
            &agent,
            workspace.as_ref(),
            generation,
        )
        .await
    }

    async fn verify_project_rule_resume_target(
        &self,
        registration: &ProjectRegistrationView,
        target: &str,
        generation: i64,
    ) -> Result<()> {
        let Some((agent, workspace)) = self
            .project_rule_target_snapshot(target, generation)
            .await?
        else {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "project resume generation is stale",
            ));
        };
        self.verify_project_rule_target_workspace(
            registration,
            &agent,
            workspace.as_ref(),
            generation,
        )
        .await?;
        validate_project_rule_resume_profile(registration, &agent)
    }

    async fn verify_project_rule_resume_after_admission(
        &self,
        registration: &ProjectRegistrationView,
        command: &Command,
    ) -> Result<()> {
        registration.validate()?;
        let target = command
            .target
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "project resume has no Agent target"))?;
        let retained_generation = command.generation.ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "project resume has no retained generation",
            )
        })?;
        let Some((agent, workspace)) = self
            .project_rule_target_snapshot(target, retained_generation)
            .await?
        else {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "project resume no longer targets its retained Agent generation",
            ));
        };
        validate_project_rule_resume_profile(registration, &agent)?;
        match workspace {
            Some(workspace) => {
                crate::automation::verify_managed_project_resume_workspace(
                    registration,
                    &workspace,
                    &agent,
                    command,
                )
                .await
            }
            None => {
                self.verify_project_rule_target_workspace(
                    registration,
                    &agent,
                    None,
                    retained_generation,
                )
                .await
            }
        }
    }

    pub(crate) async fn verify_project_rule_target_scope(
        &self,
        registration: &ProjectRegistrationView,
        target: &str,
        generation: i64,
    ) -> Result<bool> {
        let Some((agent, workspace)) = self
            .project_rule_target_snapshot(target, generation)
            .await?
        else {
            return Ok(false);
        };
        self.verify_project_rule_target_workspace(
            registration,
            &agent,
            workspace.as_ref(),
            generation,
        )
        .await?;
        Ok(true)
    }

    async fn project_rule_target_snapshot(
        &self,
        target: &str,
        expected_generation: i64,
    ) -> Result<Option<(eliot_core::Agent, Option<eliot_core::WorkspacePreparation>)>> {
        let store = self.inner.store.lock().await;
        let agent = store
            .get_agent(target)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "project action Agent was not found"))?;
        if expected_generation != agent.generation {
            return Ok(None);
        }
        let workspace = store.get_workspace(target)?;
        Ok(Some((agent, workspace)))
    }

    async fn verify_project_rule_target_workspace(
        &self,
        registration: &ProjectRegistrationView,
        agent: &eliot_core::Agent,
        workspace: Option<&eliot_core::WorkspacePreparation>,
        generation: i64,
    ) -> Result<()> {
        let target_workspace = agent.workspace.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "project action Agent has no workspace",
            )
        })?;
        if let Some(workspace) = workspace {
            crate::automation::verify_managed_project_workspace(
                registration,
                workspace,
                target_workspace,
                generation,
            )
            .await
        } else if target_workspace == registration.checkout {
            crate::automation::verify_project_registration(&self.inner.data_root, registration)
                .await
        } else {
            Err(Error::new(
                ErrorCode::NotAllowed,
                "project action workspace is not the registered checkout",
            ))
        }
    }

    pub(crate) async fn verify_project_rule_submission_target_generation(
        &self,
        request: &SubmitCommand,
    ) -> Result<()> {
        let target = request
            .target
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "project action has no Agent target"))?;
        let expected_generation = request.expected_generation.ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "project action has no expected generation",
            )
        })?;
        let store = self.inner.store.lock().await;
        let agent = store
            .get_agent(target)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "project action Agent was not found"))?;
        if agent.generation != expected_generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "project action generation is stale",
            ));
        }
        if agent.observe_only {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "native control is unavailable for an observe-only Agent",
            ));
        }
        Ok(())
    }

    async fn prepare_submission(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
    ) -> Result<PreparedSubmission> {
        authorize_command(principal, &mut request)?;
        self.prepare_submission_after_authorization(request, principal, false, false)
            .await
    }

    async fn authorize_submission_scope(
        &self,
        request: &mut SubmitCommand,
        principal: &Principal,
    ) -> Result<()> {
        if is_attachment_verb(request.verb.as_str()) {
            require_owner(principal)?;
        }
        if request.verb == "worktree.remove" {
            require_owner(principal)?;
        }
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        if let Principal::RemoteManager(grant) = principal {
            let target = request.target.as_deref().ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "remote command requires an Agent target",
                )
            })?;
            return store.require_remote_manager_member(grant, target);
        }
        hierarchy::authorize_agent_submit_scope(&store, principal, request)
    }

    async fn prepare_submission_after_authorization(
        &self,
        request: SubmitCommand,
        principal: &Principal,
        project_authority_preverified: bool,
        submission_scope_preverified: bool,
    ) -> Result<PreparedSubmission> {
        self.prepare_submission_with_routing(
            request,
            principal,
            project_authority_preverified,
            if submission_scope_preverified {
                SubmissionScope::Verified
            } else {
                SubmissionScope::Verify
            },
            routing::LaunchRouting::default(),
            false,
        )
        .await
    }

    async fn prepare_submission_with_routing(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        project_authority_preverified: bool,
        submission_scope: SubmissionScope,
        routing: routing::LaunchRouting<'_>,
        defer_launch_goal: bool,
    ) -> Result<PreparedSubmission> {
        let queued_source_snapshot = request
            .args
            .as_object_mut()
            .and_then(|args| args.remove(sources::RETAINED_SOURCE_SNAPSHOT));
        if request
            .args
            .get(eliot_core::PROVIDER_PROBE_LAUNCH_ARG)
            .is_some()
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "provider probe launch metadata is daemon-owned",
            ));
        }
        if request.probe && request.verb != "send" {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "only an explicit send may probe a provider hold",
            ));
        }
        if matches!(submission_scope, SubmissionScope::Verify) {
            self.authorize_submission_scope(&mut request, principal)
                .await?;
        }
        if !project_authority_preverified {
            self.verify_native_control_target(&request).await?;
        }
        self.check_safe_point_steer_target(&request).await?;
        if !(matches!(submission_scope, SubmissionScope::DirectRpc)
            && request.verb == "send"
            && self.lossless_quiescing())
        {
            self.check_command_admission_mode(&request.verb)?;
        }
        if request.verb == "detach" {
            self.hydrate_detach_generation(&mut request).await?;
        }
        let mut workspace = None;
        if request.verb == "launch" {
            reject_launch_derived_keys(&request.args)?;
            if self.hydrate_retained_launch(&mut request).await? {
                workspace = retained_preparation(&request.args)?;
            } else {
                let frozen = async {
                    {
                        let store = self.inner.store.lock().await;
                        hierarchy::authorize_agent_submit(&store, principal)?;
                        hierarchy::default_child_workspace(&store, &mut request)?;
                    }
                    let chat = match request.args.get("chat") {
                        None => false,
                        Some(Value::Bool(value)) => *value,
                        _ => {
                            return Err(Error::new(
                                ErrorCode::Invalid,
                                "launch chat must be a boolean",
                            ));
                        }
                    };
                    if chat {
                        require_owner(principal)?;
                        if ["workspace", "worktree", "base", "parent", "project"]
                            .iter()
                            .any(|key| request.args.get(*key).is_some())
                        {
                            return Err(Error::new(
                                ErrorCode::Invalid,
                                "chat launch omits workspace, project, parent and worktree",
                            ));
                        }
                        let configured = crate::config::load_daemon_config(&self.inner.data_root)?;
                        let root = crate::config::validate_chats_location(
                            &self.inner.data_root,
                            configured.chats_root.as_deref(),
                        )?;
                        let root = cleanup::private_chat_root(&root)?;
                        let data = std::fs::canonicalize(&self.inner.data_root).map_err(|_| {
                            Error::new(ErrorCode::Unavailable, "data root unavailable")
                        })?;
                        if root.starts_with(&data) || data.starts_with(&root) {
                            return Err(Error::new(
                                ErrorCode::Invalid,
                                "chats_root must be outside the daemon data directory",
                            ));
                        }
                        request.args["workspace"] = json!(root.to_string_lossy());
                    }
                    normalize_launch(&mut request, principal)?;
                    let parent_workspace_shared = {
                        let store = self.inner.store.lock().await;
                        hierarchy::inherit_launch_project_scope(&store, &mut request)?
                    };
                    let resolve_project = !chat && request.args.get("parent").is_none();
                    let input = self
                        .freeze_launch_admission(
                            principal,
                            &mut request,
                            resolve_project,
                            parent_workspace_shared,
                            routing,
                        )
                        .await?;
                    if !defer_launch_goal {
                        goals::launch::freeze_launch_goal(self, &mut request, principal).await?;
                    }
                    Ok(input)
                }
                .await;
                workspace = match frozen {
                    Ok(input) => input,
                    Err(error) => {
                        // Another identical admission can win while config/Git
                        // readback is in flight. Reuse its original frozen input.
                        if self.hydrate_retained_launch(&mut request).await? {
                            retained_preparation(&request.args)?
                        } else {
                            return Err(error);
                        }
                    }
                };
            }
        } else if request.verb == "attach" {
            normalize_attach(&request)?;
            if !self.hydrate_retained_attach(&mut request).await?
                && let Err(error) = freeze_attach_profile(
                    &self.inner.profile_cache,
                    &self.inner.data_root,
                    self.inner.stand_store_root.as_deref(),
                    &mut request,
                )
                .await
                && !self.hydrate_retained_attach(&mut request).await?
            {
                return Err(error);
            }
        } else if request.verb == "resume" {
            normalize_resume(&mut request)?;
        } else if matches!(
            request.verb.as_str(),
            "send" | "steer" | "inject" | "interrupt" | "approve" | "deny" | "answer"
        ) {
            validate_plugin_command_args(&request)?;
        }
        // Required sources are read and delivered before the secret check, so
        // their redacted text is checked like any other input text.
        if matches!(request.verb.as_str(), "launch" | "send") {
            if let Some(snapshot) = queued_source_snapshot {
                request.args[sources::RETAINED_SOURCE_SNAPSHOT] = snapshot;
            }
            let delivered = self.deliver_sources(&mut request).await?;
            if request.verb == "launch" && !delivered.is_empty() {
                request.args["instruction_sources"] = json!(delivered);
            }
        }
        self.reject_secret_command_args(&request)?;
        if let Some(input) = &workspace {
            let metadata = serde_json::to_value(input).map_err(|_| {
                Error::new(ErrorCode::Internal, "workspace input could not be encoded")
            })?;
            if contains_known_secret(&metadata, &self.inner.secrets) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "workspace input contains a known credential",
                ));
            }
        }
        if request.request_id.as_deref().is_some_and(|value| {
            contains_known_secret(&Value::String(value.to_owned()), &self.inner.secrets)
        }) || request.expected_turn_id.as_deref().is_some_and(|value| {
            contains_known_secret(&Value::String(value.to_owned()), &self.inner.secrets)
        }) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "durable command binding contains a known credential",
            ));
        }
        if matches!(request.verb.as_str(), "launch" | "resume" | "send")
            && request
                .args
                .get("text")
                .and_then(Value::as_str)
                .is_some_and(|text| text.len() > MAX_EVENT_BYTES)
        {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "command text exceeds the 64 KiB persisted-text limit",
            ));
        }

        self.refresh_model_hold_for_submission(&request, principal)
            .await;
        Ok(PreparedSubmission { request, workspace })
    }

    fn reject_secret_command_args(&self, request: &SubmitCommand) -> Result<()> {
        if contains_known_secret_including_keys(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "durable command text contains a known credential",
            ));
        }
        Ok(())
    }

    async fn verify_native_control_target(&self, request: &SubmitCommand) -> Result<()> {
        if is_native_control_verb(&request.verb)
            && let Some(target) = request.target.as_deref()
        {
            let store = self.inner.store.lock().await;
            // Preserve idempotent command retries; Store checks new controls
            // transactionally after resolving an existing command binding.
            if store.get_command(&request.id)?.is_none() {
                let agent = store.get_agent(target)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, format!("Agent {target} was not found"))
                })?;
                if agent.observe_only {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "native control is unavailable for an observe-only Agent",
                    ));
                }
            }
        }
        Ok(())
    }

    /// A safe-point steer waits in Store for a hook, so a live runtime that
    /// cannot take it is refused before acceptance (#906). Stale generation
    /// and turn bindings keep their Store errors; direct-RPC steers settle
    /// from their plugin. A read failure here refuses nothing: Store admission
    /// still owns the decision.
    async fn check_safe_point_steer_target(&self, request: &SubmitCommand) -> Result<()> {
        if request.verb != "steer" {
            return Ok(());
        }
        let Some(target) = request.target.as_deref() else {
            return Ok(());
        };
        let agent = {
            let store = self.inner.store.lock().await;
            if !matches!(store.get_command(&request.id), Ok(None)) {
                return Ok(());
            }
            let Ok(Some(agent)) = store.get_agent(target) else {
                return Ok(());
            };
            agent
        };
        if request
            .expected_generation
            .is_none_or(|expected| expected == agent.generation)
            && matches!(agent.state, AgentState::Busy | AgentState::Waiting)
            && agent.active_turn.as_deref().is_some_and(|turn| {
                request
                    .expected_turn_id
                    .as_deref()
                    .is_none_or(|expected| expected == turn)
            })
        {
            self.inner.plugin_host.check_steer_target(&agent)?;
        }
        Ok(())
    }

    async fn hydrate_retained_launch(&self, request: &mut SubmitCommand) -> Result<bool> {
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        if let Some(retained) = retained_launch_profile(&store, request)? {
            if request.args.get("chat") == Some(&Value::Bool(true))
                && request.args.get("workspace").is_none()
            {
                if let Some(workspace) = retained.workspace.clone() {
                    request.args["workspace"] = workspace;
                }
                request.args["project"] = json!("");
            }
            align_retained_workspace_alias(request, retained.workspace.as_ref());
            install_retained_profile(request, retained)?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn hydrate_retained_attach(&self, request: &mut SubmitCommand) -> Result<bool> {
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        install_retained_attach_profile(&store, request)
    }

    async fn hydrate_detach_generation(&self, request: &mut SubmitCommand) -> Result<()> {
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        Self::hydrate_detach_generation_from_store(&store, request)
    }

    fn hydrate_detach_generation_from_store(
        store: &eliot_store::Store,
        request: &mut SubmitCommand,
    ) -> Result<()> {
        if let Some(command) = store.get_command(&request.id)? {
            if command.verb != "detach" {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "mutation id is already bound to another command",
                ));
            }
            if request.expected_generation.is_none() {
                request.expected_generation = command.expected_generation;
            }
            return Ok(());
        }
        if request.expected_generation.is_none() {
            let target = request
                .target
                .as_deref()
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "detach requires an Agent target"))?;
            let agent = store.get_agent(target)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {target} was not found"))
            })?;
            request.expected_generation = Some(agent.generation);
        }
        Ok(())
    }

    /// Whether a top-level launch gets its own prepared worktree without any
    /// flag: Owner launches in a registered project whose `workspace` setting
    /// is not `shared` (the default for registered projects). Workers keep
    /// sharing their parent's worktree; chats never mint one.
    async fn auto_worktree_for_top_level(
        &self,
        principal: &Principal,
        request: &SubmitCommand,
    ) -> Result<bool> {
        if !matches!(principal, Principal::Owner) {
            return Ok(false);
        }
        if request.args.get("parent").is_some() {
            return Ok(false);
        }
        if request.args.get("chat") == Some(&Value::Bool(true)) {
            return Ok(false);
        }
        let Some(project) = request
            .args
            .get("registered_project")
            .and_then(Value::as_str)
        else {
            return Ok(false);
        };
        let mode = crate::config::load_project_registration_config(&self.inner.data_root)
            .map(|registrations| {
                registrations
                    .into_iter()
                    .find(|registration| registration.id == project)
                    .map(|registration| registration.workspace)
            })
            .unwrap_or(None);
        if matches!(mode, Some(crate::config::ProjectWorkspaceMode::Shared)) {
            return Ok(false);
        }
        // Auto preparation needs the exact repository root as its source: a
        // subdirectory launch keeps its shared workspace instead of failing
        // the freeze.
        let workspace = required_text(&request.args, "workspace")?;
        let identity = crate::workspace_git::WorkspaceGit::new()?
            .repository_identity(workspace)
            .await;
        Ok(identity.is_ok_and(|(root, _)| root == workspace))
    }

    async fn freeze_launch_admission(
        &self,
        principal: &Principal,
        request: &mut SubmitCommand,
        resolve_project: bool,
        parent_workspace_shared: bool,
        routing: routing::LaunchRouting<'_>,
    ) -> Result<Option<WorkspacePreparationInput>> {
        if matches!(principal, Principal::Agent { .. })
            && request.args.get("base").is_some()
            && request.args.get("worktree").is_none()
        {
            return Err(Error::new(ErrorCode::Invalid, "base requires worktree"));
        }
        if self
            .freeze_launch_profile(principal, request, routing)
            .await?
        {
            self.freeze_project_command_guards(request).await?;
            return retained_preparation(&request.args);
        }
        let launch = LaunchCommandArgs::read(&request.args)?;
        let profile = LaunchCommandArgs::required_text(launch.profile.as_deref(), "profile")?;
        self.refresh_model_hold(profile, &request.args["profile_snapshot"])
            .await;
        if let Some(source) = routing.audit_source {
            // The auditor uses the already prepared checkout of this Goal.
            // It gets a single linked input and no project Goal or setup.
            request.args["registered_project"] = json!(source.project);
            return Ok(None);
        }
        // A switch that requests neither a workspace nor a branch keeps its
        // source checkout: reuse was selected before preparation, so no
        // worktree is minted even under the automatic policy.
        if request
            .args
            .as_object_mut()
            .and_then(|args| args.remove("switch_reuse_source_checkout"))
            .is_some()
        {
            self.freeze_project_command_guards(request).await?;
            return Ok(None);
        }
        let mut registered_checkout = None;
        if resolve_project {
            let workspace = std::path::Path::new(LaunchCommandArgs::required_text(
                launch.workspace.as_deref(),
                "workspace",
            )?);
            let registration = if matches!(principal, Principal::Owner) {
                crate::bootstrap::discover_project(
                    &self.inner.data_root,
                    &self.inner.store,
                    workspace,
                    &self.secret_policy_snapshot(),
                )
                .await?
                .project
            } else {
                match crate::bootstrap::resolve_registered_project(&self.inner.data_root, workspace)
                    .await?
                {
                    Some(project) => {
                        let store = self.inner.store.lock().await;
                        store.get_project_registration("owner", &project)?
                    }
                    None => None,
                }
            };
            if let Some(project) = registration {
                request.args["registered_project"] = json!(project.id);
                registered_checkout = Some(project.checkout);
            }
        } else if let Some(project) = launch
            .registered_project
            .as_deref()
            .filter(|project| !project.trim().is_empty())
        {
            let store = self.inner.store.lock().await;
            registered_checkout = store
                .get_project_registration("owner", project)?
                .map(|registration| registration.checkout);
        }
        self.freeze_project_command_guards(request).await?;
        // A requested branch name always wins, but even an explicit branch
        // lands in the standard directory. A bare `--worktree` (an empty
        // value) or a top-level launch in a `worktree`-mode project generates
        // the standard branch instead. Agent children opt in explicitly.
        let requested = launch
            .worktree
            .as_deref()
            .filter(|branch| !branch.is_empty());
        // A bare --worktree still requests preparation.
        let explicit_worktree = launch.worktree.is_some();
        if !explicit_worktree
            && request.args.get("auto_worktree").is_none()
            && !self.auto_worktree_for_top_level(principal, request).await?
        {
            if !parent_workspace_shared
                && request
                    .args
                    .get("profile_snapshot")
                    .and_then(|profile| profile.get("setup"))
                    .and_then(Value::as_array)
                    .is_some_and(|setup| !setup.is_empty())
            {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "profile setup requires --worktree",
                ));
            }
            return Ok(None);
        }
        let (project_slug, task_slug) = generated_naming(&self.inner.data_root, request).await?;
        if contains_known_secret(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "durable launch contains a known credential",
            ));
        }
        let snapshot = request
            .args
            .get("profile_snapshot")
            .ok_or_else(|| Error::new(ErrorCode::Internal, "launch profile was not frozen"))?;
        let base = launch.base.as_deref();
        // When launching or switching from a retained linked worktree of a
        // registered project, resolve the base commit from that worktree while
        // freezing the new worktree against the project's registered checkout.
        let retained_workspace =
            LaunchCommandArgs::required_text(launch.workspace.as_deref(), "workspace")?;
        let child_worktree = matches!(principal, Principal::Agent { .. }) && explicit_worktree;
        if child_worktree && registered_checkout.is_none() {
            registered_checkout = self
                .inner
                .store
                .lock()
                .await
                .get_workspace_by_path(retained_workspace)?
                .map(|workspace| workspace.repo_path);
        }
        let freeze_repo = registered_checkout
            .as_deref()
            .filter(|checkout| !checkout.trim().is_empty())
            .unwrap_or(retained_workspace);
        let base_repo = (freeze_repo != retained_workspace).then_some(retained_workspace);
        let input = self
            .inner
            .workspaces
            .freeze_launch(
                freeze_repo,
                requested,
                base,
                base_repo,
                child_worktree,
                &project_slug,
                &task_slug,
                snapshot,
            )
            .await?;
        let metadata = serde_json::to_value(&input)
            .map_err(|_| Error::new(ErrorCode::Internal, "workspace input could not be encoded"))?;
        request
            .args
            .as_object_mut()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?
            .insert("workspace_preparation".to_owned(), metadata);
        Ok(Some(input))
    }

    /// Freeze the daemon-owned launch default for a Codex or Muse snapshot
    /// that omits its model: resolve the native default through the
    /// existing shared catalogue read, then retain it
    /// separately from the caller's omitted request, so the plugins
    /// translate an already-decided launch. `requested.model` stays null;
    /// the effective model is the frozen `daemon_model` (Codex) or the
    /// server default (Muse). Muse defers to the server default, so only
    /// an empty catalogue refuses there. A read failure leaves the
    /// snapshot untouched for the plugin's native admission. Explicit
    /// models, routed Codex profiles (the Responses route requires an
    /// explicit model id) and other harnesses pass through untouched.
    async fn resolve_launch_default(
        &self,
        harness: &str,
        cache_label: &str,
        snapshot: &mut Value,
        deadline: std::time::Instant,
    ) -> Result<()> {
        if HarnessCapabilities::of(harness).launch_default_policy
            == eliot_core::api::harness::LaunchDefaultPolicy::None
        {
            return Ok(());
        }
        // Routed Codex profiles keep their own rule: the Responses route
        // requires an explicit model id, enforced by the plugin at launch.
        if snapshot.get("route_binding").is_some_and(Value::is_object) {
            return Ok(());
        }
        let omitted = snapshot
            .get("model")
            .and_then(Value::as_str)
            .is_none_or(|model| model.trim().is_empty());
        if !omitted {
            return Ok(());
        }
        if snapshot
            .get("daemon_model")
            .and_then(Value::as_str)
            .is_some_and(|model| !model.trim().is_empty())
        {
            return Ok(());
        }
        // Ad-hoc launches share the catalogue's executable/version/route
        // key and its `adhoc` label.
        let response = match self
            .launch_catalogue(harness, snapshot.clone(), cache_label, deadline)
            .await
        {
            Ok(response) => response,
            Err(_) => return Ok(()),
        };
        if let Some(model) = catalog::launch_model_default(harness, &response)? {
            snapshot["daemon_model"] = Value::String(model);
        }
        Ok(())
    }

    async fn freeze_project_command_guards(&self, request: &mut SubmitCommand) -> Result<()> {
        if request
            .args
            .get("profile_snapshot")
            .and_then(|snapshot| snapshot.get(crate::command_guard::SNAPSHOT_FIELD))
            .is_some()
        {
            return Ok(());
        }
        let project_id = request
            .args
            .get("registered_project")
            .and_then(Value::as_str)
            .filter(|project| !project.trim().is_empty())
            .map(str::to_owned);
        let guards = if let Some(project_id) = project_id {
            let registrations =
                crate::config::load_project_registration_config(&self.inner.data_root)?;
            let registration = registrations
                .iter()
                .find(|registration| registration.id == project_id)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "registered project command guard policy is unavailable",
                    )
                })?;
            serde_json::to_value(&registration.command_guards).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "project command guards could not be frozen",
                )
            })?
        } else if let Some(parent_id) = request.args.get("parent").and_then(Value::as_str) {
            let store = self.inner.store.lock().await;
            let parent = store
                .get_agent(parent_id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "launch parent was not found"))?;
            parent
                .profile_snapshot
                .get(crate::command_guard::SNAPSHOT_FIELD)
                .cloned()
                .unwrap_or_else(|| Value::Array(Vec::new()))
        } else {
            request
                .args
                .get("profile_snapshot")
                .and_then(|snapshot| snapshot.get(crate::command_guard::SNAPSHOT_FIELD))
                .cloned()
                .unwrap_or_else(|| Value::Array(Vec::new()))
        };
        let snapshot = request
            .args
            .get_mut("profile_snapshot")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Internal,
                    "launch profile snapshot is not an object",
                )
            })?;
        if guards.as_array().is_some_and(|guards| !guards.is_empty()) {
            snapshot.insert(crate::command_guard::SNAPSHOT_FIELD.to_owned(), guards);
        }
        Ok(())
    }

    async fn freeze_launch_profile(
        &self,
        principal: &Principal,
        request: &mut SubmitCommand,
        routing: routing::LaunchRouting<'_>,
    ) -> Result<bool> {
        if self.hydrate_retained_launch(request).await? {
            return Ok(true);
        }

        let launch = LaunchCommandArgs::read(&request.args)?;
        check_named_launch_selectors(&request.args, &launch, principal)?;

        // Ad-hoc Owner launch: freeze a profile-equivalent snapshot from
        // built-in per-harness defaults plus flags. Agent principals keep
        // the profile and child_profiles rules; they cannot ad-hoc launch.
        if request.args.get("harness").is_some() {
            if !matches!(principal, Principal::Owner) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "ad-hoc launch requires the Owner principal",
                ));
            }
            let harness = launch.harness.as_deref().ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "launch harness must be a non-empty string",
                )
            })?;
            let harness = crate::adhoc::validate_adhoc_harness(harness)?;
            let profile_name = crate::adhoc::adhoc_profile_name(&harness);
            let launch = switch::carry_launch_selection(
                &mut request.args,
                routing,
                &harness,
                &profile_name,
            )?;
            let model = launch.model;
            let effort = launch.effort;
            let explicit_model = model.is_some();
            let explicit_effort = effort.is_some();
            for (field, parsed, message) in [
                (
                    "auth",
                    &launch.auth,
                    "launch auth must be an integration selector string",
                ),
                (
                    "cmd",
                    &launch.cmd,
                    "launch cmd must be an executable path string",
                ),
                (
                    "access",
                    &launch.access,
                    "launch access must be ask, auto or full",
                ),
            ] {
                if parsed.is_none() && request.args.get(field).is_some() {
                    return Err(Error::new(ErrorCode::Invalid, message));
                }
            }
            let auth = launch.auth;
            let access = launch.access;
            let explicit_cmd = launch.cmd;
            // An explicit `--cmd` pins the native executable (e.g. a Muse
            // binary version the launcher no longer marks current);
            // otherwise the installed executable is discovered on the
            // blocking pool. Shape is validated with the frozen snapshot
            // below.
            let install = eliot_plugin::install::discovery_for(&harness)?;
            let (cmd, selected_version) = match explicit_cmd.as_deref() {
                Some(cmd)
                    if matches!(
                        install.strategy,
                        eliot_plugin::install::InstallStrategy::MetadataVersion(_)
                    ) =>
                {
                    let cmd = crate::adhoc::validate_native_cmd(&profile_name, cmd)?;
                    let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
                    let (cmd, version) =
                        crate::adhoc::reader_executable(&cmd, &harness, deadline).await?;
                    (Some(cmd), version)
                }
                Some(_) if !crate::adhoc::has_ranked_install_candidates(&harness) => {
                    (explicit_cmd, None)
                }
                selector => {
                    let candidate =
                        crate::adhoc::resolve_profile_command(&profile_name, &harness, selector)
                            .await?;
                    (Some(candidate.cmd), candidate.version)
                }
            };
            let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
            let mut snapshot = crate::adhoc::blocking_discovery(deadline, move || {
                crate::adhoc::adhoc_snapshot(
                    &harness,
                    model.as_deref(),
                    effort.as_deref(),
                    cmd,
                    crate::adhoc::AdhocAuth::Resolve(auth.as_deref()),
                    access.as_deref(),
                )
            })
            .await??;
            if explicit_model {
                snapshot["model_source"] = json!("launch");
            } else if snapshot.get("model").is_some() {
                snapshot["model_source"] = json!("default");
            }
            if explicit_effort {
                snapshot["effort_source"] = json!("launch");
            }
            crate::config::stamp_cloud_mcp_hostname(&mut snapshot, &self.inner.data_root);
            crate::config::capture_native_store_inputs(
                &mut snapshot,
                self.inner.stand_store_root.as_deref(),
            )?;
            crate::config::capture_build_inputs(&mut snapshot, |name| std::env::var_os(name))?;
            let harness = snapshot
                .get("harness")
                .and_then(Value::as_str)
                .filter(|harness| !harness.trim().is_empty())
                .ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "resolved profile must name its harness")
                })?
                .to_owned();
            if let Some(version) = selected_version {
                snapshot["cmd_version"] = Value::String(version);
            }
            let profile_name = crate::adhoc::adhoc_profile_name(&harness);
            // Keep the requested harness/model/effort/cmd/auth/access beside
            // the frozen snapshot: same-ID retries bind the exact requested
            // payload (a changed model is id_conflict), while the frozen
            // snapshot stays the replay-stable source for dispatch.
            if let Some(args) = request.args.as_object_mut() {
                args.insert("profile".to_owned(), Value::String(profile_name.clone()));
            }
            // The catalogue caches ad-hoc reads under `adhoc`, never
            // `adhoc-<harness>`: the freeze shares that key.
            self.resolve_launch_default(&harness, "adhoc", &mut snapshot, deadline)
                .await?;
            install_frozen_profile(request, &harness, snapshot, true)?;
            {
                let store = self.inner.store.lock().await;
                hierarchy::check_agent_launch_authority(&store, principal, request)?;
            }
            return Ok(false);
        }

        if request.args.get("profile").is_none() {
            let (name, harness, mut snapshot) = self
                .route_launch_profile(principal, request, routing)
                .await?;
            request.args["profile"] = Value::String(name.clone());
            let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
            self.resolve_launch_default(&harness, &name, &mut snapshot, deadline)
                .await?;
            if routing.switch_source.is_some() {
                let launch =
                    switch::carry_launch_selection(&mut request.args, routing, &harness, &name)?;
                self.validate_named_launch_selection(&harness, &name, &snapshot, &launch, deadline)
                    .await?;
                launch.freeze_saved_selectors(&mut snapshot);
            }
            install_frozen_profile(request, &harness, snapshot, true)?;
            let store = self.inner.store.lock().await;
            hierarchy::check_agent_launch_authority(&store, principal, request)?;
            return Ok(false);
        }

        // Agent-principal child launches default to the parent profile and
        // reuse the parent's frozen snapshot verbatim (including the
        // dispatch-derived `native_store_binding` the parent gained at its
        // own dispatch, which a fresh resolve would lack). A named profile
        // that differs from the parent's must be in the parent snapshot's
        // captured `child_profiles`; the captured list governs, so a later
        // config edit cannot widen an already-running manager. The allowed
        // child profile resolves now, before any native effect, and must use
        // its own harness policy. Same-harness children retain the existing
        // credential and model-only confinement; cross-harness children use
        // the Owner-approved profile's bindings and inherit capacity bounds.
        let agent_child_snapshot = if matches!(principal, Principal::Agent { .. })
            && request.args.get("parent").is_some()
        {
            let parent_id = launch.parent.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::Invalid, "launch parent must be an Agent id")
            })?;
            let parent = {
                let store = self.inner.store.lock().await;
                store.get_agent(parent_id)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        format!("Agent {parent_id} was not found"),
                    )
                })?
            };
            if !parent.profile_snapshot.is_object() {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "retained parent profile snapshot is malformed",
                ));
            }
            let requested = launch.profile.as_deref();
            if requested.is_some_and(|name| name != parent.profile) {
                let name = requested
                    .ok_or_else(|| Error::new(ErrorCode::Internal, "launch profile vanished"))?;
                let allowed = parent
                    .profile_snapshot
                    .get("child_profiles")
                    .and_then(Value::as_array)
                    .is_some_and(|allowed| {
                        allowed.iter().any(|entry| entry.as_str() == Some(name))
                    });
                if !allowed {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        format!(
                            "Agent children of {parent_id} may only use the parent profile or its frozen child_profiles"
                        ),
                    ));
                }
                let mut snapshot = self.resolve_profile_cached(name)?;
                crate::config::capture_native_store_inputs(
                    &mut snapshot,
                    self.inner.stand_store_root.as_deref(),
                )?;
                crate::config::capture_build_inputs(&mut snapshot, |name| std::env::var_os(name))?;
                let harness = snapshot
                    .get("harness")
                    .and_then(Value::as_str)
                    .filter(|harness| !harness.trim().is_empty())
                    .ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "resolved profile must name its harness")
                    })?
                    .to_owned();
                hierarchy::inherit_child_launch_bounds(&mut snapshot, &parent)?;
                let command_bound = harness == parent.harness;
                if command_bound {
                    crate::adhoc::inherit_profile_command(
                        &mut snapshot,
                        &parent.profile_snapshot,
                        &harness,
                    )?;
                }
                Some((name.to_owned(), snapshot, harness, command_bound, false))
            } else {
                let mut snapshot = parent.profile_snapshot.clone();
                if launch.has_selection() {
                    LaunchCommandArgs::restore_saved_selectors(&mut snapshot);
                }
                Some((parent.profile, snapshot, parent.harness, true, true))
            }
        } else {
            None
        };
        let (name, mut snapshot, harness, command_bound, reused) = match agent_child_snapshot {
            Some(selected) => selected,
            None => {
                let profile_name = launch.profile.as_deref().ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "profile must be a non-empty string")
                })?;
                let mut snapshot = self.resolve_profile_cached(profile_name)?;
                crate::config::capture_native_store_inputs(
                    &mut snapshot,
                    self.inner.stand_store_root.as_deref(),
                )?;
                crate::config::capture_build_inputs(&mut snapshot, |name| std::env::var_os(name))?;
                let harness = snapshot
                    .get("harness")
                    .and_then(Value::as_str)
                    .filter(|harness| !harness.trim().is_empty())
                    .ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "resolved profile must name its harness")
                    })?
                    .to_owned();
                let command_bound = if let Some(source) = routing.provider_source {
                    crate::adhoc::inherit_profile_command(&mut snapshot, source, &harness)?;
                    let authority_matches = if routing.growth_switch {
                        eliot_core::growth_switch_authority_matches(source, &snapshot)?
                    } else {
                        eliot_core::provider_switch_authority(&snapshot)?
                            == eliot_core::provider_switch_authority(source)?
                    };
                    if !authority_matches {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "profile authority differs from the source generation",
                        ));
                    }
                    true
                } else {
                    false
                };
                (
                    profile_name.to_owned(),
                    snapshot,
                    harness,
                    command_bound,
                    false,
                )
            }
        };
        // The retained wire shape keeps the named profile so Store admission
        // can bind the child row to the parent's profile without guessing.
        if let Some(args) = request.args.as_object_mut() {
            args.insert("profile".to_owned(), Value::String(name.clone()));
        }
        let launch = if routing.switch_source.is_some() {
            switch::carry_launch_selection(&mut request.args, routing, &harness, &name)?
        } else {
            launch
        };
        if matches!(principal, Principal::Agent { .. }) {
            launch.check_delegated_selectors(&snapshot)?;
            install_frozen_profile(request, &harness, snapshot.clone(), true)?;
            let store = self.inner.store.lock().await;
            hierarchy::check_agent_launch_authority(&store, principal, request)?;
        }
        if command_bound {
            let cmd = crate::adhoc::explicit_profile_command(&snapshot, &harness);
            if crate::adhoc::has_ranked_install_candidates(&harness) && cmd.is_none() {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "inherited Claude snapshot has no frozen executable path",
                ));
            }
            if let Some(cmd) = cmd
                && !crate::adhoc::profile_command_exists(cmd)
            {
                return Err(crate::adhoc::missing_profile_command_refusal(
                    &name, &harness, cmd, None,
                ));
            }
        } else {
            let candidate = if let Some(candidate) = routing.harness_check_candidate {
                let version = candidate.version.as_deref().ok_or_else(|| {
                    Error::new(ErrorCode::Unavailable, "installed version is unavailable")
                })?;
                if harness_check::check_model_rank(&snapshot).is_none() {
                    return Err(Error::new(
                        ErrorCode::Unavailable,
                        "the check profile has no cheap model",
                    ));
                }
                harness_check::configure_check_snapshot(&mut snapshot, &harness, version);
                candidate.clone()
            } else {
                let selector = snapshot.get("cmd").and_then(Value::as_str);
                crate::adhoc::resolve_profile_command(&name, &harness, selector).await?
            };
            crate::adhoc::write_profile_command_snapshot(&mut snapshot, candidate)?;
        }
        // Reused parent snapshots already carry their frozen default; only
        // freshly resolved child snapshots need a freeze. The label matches
        // the catalogue's named-profile key.
        let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        if !reused {
            self.resolve_launch_default(&harness, &name, &mut snapshot, deadline)
                .await?;
        }
        self.validate_named_launch_selection(&harness, &name, &snapshot, &launch, deadline)
            .await?;
        launch.freeze_saved_selectors(&mut snapshot);
        install_frozen_profile(request, &harness, snapshot, true)?;
        {
            let store = self.inner.store.lock().await;
            hierarchy::check_agent_launch_authority(&store, principal, request)?;
        }
        self.check_automatic_harness_admission(principal, routing, &harness)
            .await?;
        Ok(false)
    }

    async fn provider_holds(
        &self,
        params: RpcParams<'_, eliot_core::api::ProviderHoldsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProviderHoldsResponse>> {
        require_owner(principal)?;
        let request: ProviderHoldsRequest = params.decode()?;
        request.validate()?;
        let response = self
            .inner
            .store
            .lock()
            .await
            .list_provider_holds(request.after.as_deref(), request.effective_limit())?;
        RpcReply::encode(response).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "provider hold page could not be encoded",
            )
        })
    }

    async fn provider_clear_hold(
        &self,
        params: RpcParams<'_, eliot_core::api::ProviderClearHoldRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProviderClearHoldResponse>> {
        require_owner(principal)?;
        if contains_known_secret_including_keys(params.as_value(), &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "provider correction contains a known credential",
            ));
        }
        let request: ProviderClearHoldRequest = params.decode()?;
        request.validate()?;
        let change = {
            let mut store = self.inner.store.lock().await;
            owner_inbox::check_binding(&store)?;
            let change = store.clear_provider_hold("owner", &request, now_ms())?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        self.signal_launch_arbitration();
        RpcReply::encode(change.value).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "provider correction could not be encoded",
            )
        })
    }

    async fn project_get(
        &self,
        params: RpcParams<'_, eliot_core::api::discovery::ProjectGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectRegistrationView>> {
        require_owner(principal)?;
        let request: ProjectGetRequest = params.decode()?;
        request.validate()?;
        let registration = {
            let store = self.inner.store.lock().await;
            let mut registration = store
                .get_project_registration("owner", &request.id)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "project registration was not found")
                })?;
            registration.policy_usage = store.project_policy_usage(&registration.id, now_ms())?;
            registration
        };
        let mut registrations = [registration];
        self.project_git_readbacks(&mut registrations, true, request.include_git_state)
            .await;
        display_project_registration(&mut registrations[0]);
        let [registration] = registrations;
        registration.validate()?;
        RpcReply::encode(registration).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "project registration could not be encoded",
            )
        })
    }

    async fn project_list(
        &self,
        params: RpcParams<'_, eliot_core::api::discovery::ProjectListViewRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<Vec<eliot_core::api::ProjectRegistrationView>>> {
        require_owner(principal)?;
        let request: ProjectListViewRequest = params.decode()?;
        let mut registrations = {
            let store = self.inner.store.lock().await;
            let mut registrations = store.list_project_registrations("owner", None, PAGE_MAX)?;
            let now = now_ms();
            let projects: Vec<_> = registrations
                .iter()
                .map(|registration| registration.id.as_str())
                .collect();
            let policy_usage = store.project_policy_usage_for_projects(&projects, now)?;
            for (registration, policy_usage) in registrations.iter_mut().zip(policy_usage) {
                registration.policy_usage = policy_usage;
            }
            registrations
        };
        self.project_git_readbacks(&mut registrations, false, request.include_git_state)
            .await;
        for registration in &mut registrations {
            display_project_registration(registration);
        }
        for registration in &registrations {
            registration.validate()?;
        }
        RpcReply::encode(registrations).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "project registrations could not be encoded",
            )
        })
    }

    async fn project_git_readbacks(
        &self,
        registrations: &mut [ProjectRegistrationView],
        single: bool,
        include_git_state: bool,
    ) {
        let reporter = crate::daemon::workers::WorkerReporter::new(
            self.clone(),
            self.secret_policy_snapshot(),
        );
        self.inner
            .monitoring
            .project_readbacks(registrations, single, include_git_state, &reporter)
            .await;
    }

    /// Owner page of the worktrees Swarm manages, from the retained
    /// workspace preparations (not from Agent project labels).
    async fn workspace_list(
        &self,
        params: RpcParams<'_, eliot_core::api::WorkspaceListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::WorkspaceListResponse>> {
        require_owner(principal)?;
        let request: eliot_core::api::WorkspaceListRequest = params.decode()?;
        request.validate()?;
        let (rows, total, truncated) = self
            .inner
            .store
            .lock()
            .await
            .list_managed_workspaces(request.after.as_deref(), request.limit)?;
        let workspaces: Vec<eliot_core::api::ManagedWorkspaceView> = rows
            .into_iter()
            .map(|row| eliot_core::api::ManagedWorkspaceView {
                agent: row.agent,
                project: row.project,
                repo_path: row.repo_path,
                branch: row.requested_branch,
                worktree_path: row.worktree_path,
                phase: row.phase,
                updated_at: row.updated_at,
            })
            .collect();
        let response = eliot_core::api::WorkspaceListResponse {
            next: workspaces.last().map(|row| row.agent.clone()),
            truncated: truncated && !workspaces.is_empty(),
            total,
            workspaces,
        };
        request.validate_response(&response)?;
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "workspace.list could not be encoded"))
    }

    async fn project_discover(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectDiscoverRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectDiscoverResponse>> {
        require_owner(principal)?;
        let request: ProjectDiscoverRequest = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        let response = crate::bootstrap::discover_project(
            &self.inner.data_root,
            &self.inner.store,
            std::path::Path::new(&request.workspace),
            &policy,
        )
        .await?;
        request.validate_response(&response)?;
        RpcReply::encode(response).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "project discovery could not be encoded",
            )
        })
    }

    async fn rule_get(
        &self,
        params: RpcParams<'_, eliot_core::api::RuleGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::RuleShowView>> {
        require_owner(principal)?;
        let request: RuleGetRequest = params.decode()?;
        request.validate()?;
        let rule_principal = rule_principal(request.project.as_deref());
        let show = {
            let store = self.inner.store.lock().await;
            match store.get_rule_show(&rule_principal, &request.id)? {
                Some(show) => show,
                None if request.project.is_none() && store.rule_project_exists(&request.id)? => {
                    return Err(Error::new(
                        ErrorCode::NotFound,
                        "rule is defined in a project. Use --project PROJECT",
                    ));
                }
                None => return Err(Error::new(ErrorCode::NotFound, "rule was not found")),
            }
        };
        let state = &show.state;
        if state.validate().is_err() || state.id != request.id || state.project != request.project {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "stored rule namespace differs from the request",
            ));
        }
        let mut result = RpcReply::encode(show)
            .map_err(|_| Error::new(ErrorCode::Internal, "rule state could not be encoded"))?;
        self.redact_native_value(result.as_value_mut());
        Ok(result)
    }

    async fn timer_get(
        &self,
        params: RpcParams<'_, eliot_core::api::TimerGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::TimerStateView>> {
        require_owner(principal)?;
        let request: TimerGetRequest = params.decode()?;
        request.validate()?;
        let rule_principal = rule_principal(request.project.as_deref());
        let store = self.inner.store.lock().await;
        let state = rules::timer_readback(&store, &rule_principal, &request.id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "timer was not found"))?;
        request.validate_response(&state)?;
        RpcReply::encode(state)
            .map_err(|_| Error::new(ErrorCode::Internal, "timer state could not be encoded"))
    }

    pub(crate) fn install_rule_definitions(
        &self,
        principal: &str,
        definitions: &[(i64, RuleDefinition)],
        completion_interests: Vec<crate::automation::CompletionRuleInterest>,
    ) {
        if principal == "owner" {
            let active = definitions
                .iter()
                .filter_map(|(_, definition)| definition.id.strip_prefix("assignment-"))
                .collect();
            self.inner
                .assignment_observations
                .lock_recover()
                .retain_queues(&active);
        }
        let mut stored = self.inner.rule_definitions.lock_recover();
        stored.retain(|(stored_principal, _), _| stored_principal != principal);
        stored.extend(definitions.iter().map(|(revision, definition)| {
            (
                (principal.to_owned(), definition.id.clone()),
                (*revision, definition.clone()),
            )
        }));
        self.inner
            .plugin_host
            .install_completion_interests(principal, completion_interests);
    }

    pub(crate) fn mark_rule_inventory_ready(&self) {
        self.set_rule_inventory_ready(true);
    }

    pub(crate) fn set_rule_inventory_ready(&self, ready: bool) {
        self.inner
            .rule_inventory_ready
            .store(ready, Ordering::Release);
    }

    pub(crate) fn rule_inventory_ready(&self) -> bool {
        self.inner.rule_inventory_ready.load(Ordering::Acquire)
    }

    pub(crate) fn remove_completion_interest(&self, principal: &str, id: &str) {
        self.inner
            .plugin_host
            .remove_completion_interest(principal, id);
    }

    fn rule_definition(&self, principal: &str, id: &str) -> Option<(i64, RuleDefinition)> {
        self.inner
            .rule_definitions
            .lock_recover()
            .get(&(principal.to_owned(), id.to_owned()))
            .cloned()
    }

    pub(crate) fn install_rule_source_files(
        &self,
        principal: &str,
        files: &HashMap<String, String>,
    ) {
        let mut stored = self.inner.rule_source_files.lock_recover();
        if files.is_empty() {
            stored.remove(principal);
        } else if stored.get(principal) != Some(files) {
            stored.insert(principal.to_owned(), files.clone());
        }
    }

    fn rule_source_file(&self, principal: &str, id: &str) -> Option<String> {
        self.inner
            .rule_source_files
            .lock_recover()
            .get(principal)?
            .get(id)
            .cloned()
    }

    pub(crate) async fn initialize_rules(
        &self,
        principal: &str,
        definitions: &[eliot_store::RuleDefinitionInput],
        timers: &[TimerDefinitionInput],
        registration_now: i64,
        absent_from_source: &[&str],
        source_files: &HashMap<String, String>,
    ) -> Result<Vec<RuleProcessingState>> {
        self.validate_rule_definitions(principal, definitions)
            .await?;

        let change = {
            let mut store = self.inner.store.lock().await;
            let change = store.reconcile_rule_definitions(
                principal,
                definitions,
                timers,
                registration_now,
                absent_from_source,
            )?;
            // rule.list holds this Store lock while reading the source map.
            self.install_rule_source_files(principal, source_files);
            self.publish_locked(&change.events);
            change
        };
        if !change.events.is_empty() {
            self.signal_progress();
        }
        self.rule_processing(principal).await
    }

    pub(crate) async fn validate_rule_definitions(
        &self,
        principal: &str,
        definitions: &[eliot_store::RuleDefinitionInput],
    ) -> Result<()> {
        // Check every canonical definition before the first durable seed. Rule
        // text is persisted by Store and must use the same known-secret policy
        // as command semantic data.
        for definition in definitions {
            let value = definition.validated_value()?;
            if contains_known_secret_including_keys(&value, &self.inner.secrets) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "rule definition contains a known credential",
                ));
            }
        }
        for state in self.rule_processing(principal).await? {
            for canonical in
                std::iter::once(&state.current_definition).chain(state.retiring_definition.iter())
            {
                let value: Value = serde_json::from_str(canonical).map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "stored rule definition is invalid",
                    )
                })?;
                if contains_known_secret_including_keys(&value, &self.inner.secrets) {
                    return Err(Error::new(
                        ErrorCode::SecretInPayload,
                        "stored rule definition contains a known credential",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn reconcile_configured_projects(
        &self,
        inputs: &[ProjectRegistrationInput],
        expected_revision: Option<&str>,
    ) -> Result<Vec<ProjectRegistrationView>> {
        let change = {
            let mut store = self.inner.store.lock().await;
            if crate::config::settings::current_revision(&self.inner.data_root)?.as_deref()
                != expected_revision
            {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "project settings changed during reconciliation",
                ));
            }
            let change = store.reconcile_project_registrations("owner", inputs, now_ms())?;
            self.publish_locked(&change.events);
            change
        };
        if !change.events.is_empty() {
            self.signal_progress();
        }
        Ok(change.value)
    }

    pub(crate) async fn rule_processing(
        &self,
        principal: &str,
    ) -> Result<Vec<RuleProcessingState>> {
        let mut after_id = None;
        let mut states = Vec::new();
        loop {
            let page = self.inner.store.lock().await.list_rule_processing_states(
                principal,
                after_id.as_deref(),
                PAGE_MAX,
            )?;
            let page_len = page.len();
            if page_len == 0 {
                break;
            }
            for state in page {
                after_id = Some(state.view.id.clone());
                states.push(state);
            }
            if page_len < PAGE_MAX {
                break;
            }
        }
        Ok(states)
    }

    pub(crate) async fn settle_rule_backlog(
        &self,
        principal: &str,
        state: &RuleStateView,
        through: i64,
        max_events: i64,
        now: i64,
    ) -> Result<RuleProcessingState> {
        let change = {
            let mut store = self.inner.store.lock().await;
            let change = store.settle_rule_backlog(principal, state, through, max_events, now)?;
            self.publish_locked(&change.events);
            change
        };
        if !change.events.is_empty() {
            self.signal_progress();
        }
        Ok(change.value)
    }

    pub(crate) async fn get_rule_timer(
        &self,
        principal: &str,
        id: &str,
    ) -> Result<Option<TimerStateView>> {
        self.inner.store.lock().await.get_timer_state(principal, id)
    }

    pub(crate) async fn list_due_rule_timers(
        &self,
        principal: &str,
        after_id: Option<&str>,
        due_by_ms: i64,
        limit: usize,
    ) -> Result<Vec<TimerStateView>> {
        self.inner
            .store
            .lock()
            .await
            .list_due_timer_states(principal, after_id, due_by_ms, limit)
    }

    pub(crate) async fn replay_rule_timer_slot(
        &self,
        principal: &str,
        state: &TimerStateView,
        scheduled_at_ms: i64,
    ) -> Result<Option<TimerSlotAdmission>> {
        self.inner
            .store
            .lock()
            .await
            .replay_timer_slot(principal, state, scheduled_at_ms)
    }

    pub(crate) async fn commit_rule_timer_slot(
        &self,
        principal: &str,
        project: Option<&ProjectRegistrationView>,
        state: &TimerStateView,
        slot: TimerSlotCommit,
        arbitration: Option<eliot_store::ArbitratedTimer>,
        now: i64,
    ) -> Result<Option<TimerSlotAdmission>> {
        let scheduled_at_ms = slot.scheduled_at_ms;
        let was_arbitrated = arbitration.is_some();
        let admission = {
            let mut store = self.inner.store.lock().await;
            if let Some(admission) = store.replay_timer_slot(principal, state, scheduled_at_ms)? {
                admission
            } else {
                if let Some(action) = slot.action.as_ref() {
                    validate_prepared_rule_launch_command(action)?;
                    validate_rule_resume_action(action, project)?;
                }
                if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                    return Ok(None);
                }
                if let Some(expected) = project {
                    let current = store
                        .get_project_registration("owner", &expected.id)?
                        .ok_or_else(|| {
                            Error::new(ErrorCode::NotAllowed, "project registration was removed")
                        })?;
                    if &current != expected {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "project registration changed before timer admission",
                        ));
                    }
                }
                let admission =
                    store.commit_timer_slot_arbitrated(principal, state, slot, arbitration, now)?;
                self.publish_locked(&admission.events);
                admission
            }
        };
        if admission.is_new
            && let Some(child) = &admission.child
        {
            self.schedule_rule_admission(child);
        }
        if admission.is_new {
            self.signal_progress();
            if was_arbitrated {
                self.signal_launch_arbitration();
            }
        }
        Ok(Some(admission))
    }

    pub(crate) async fn commit_folder_timer_slot(
        &self,
        state: &TimerStateView,
        slot: TimerSlotCommit,
        rule_revision: i64,
        input: eliot_store::FolderTaskInput,
        now: i64,
    ) -> Result<Option<TimerSlotAdmission>> {
        let secrets = self.secret_policy_snapshot();
        let mut store = self.inner.store.lock().await;
        if !self.rule_firings_open() {
            return Ok(None);
        }
        self.flush_task_controls(&mut store)?;
        let admission =
            store.commit_folder_timer_slot(state, slot, rule_revision, input, &secrets, now)?;
        self.publish_locked(&admission.events);
        if admission.is_new {
            self.signal_progress();
        }
        Ok(Some(admission))
    }

    pub(crate) fn subscribe_rule_events(&self) -> broadcast::Receiver<Event> {
        self.inner.bus.subscribe()
    }

    pub(crate) async fn rule_high_water(&self) -> Result<i64> {
        self.inner.store.lock().await.high_water()
    }

    pub(crate) async fn read_rule_events(
        &self,
        after: i64,
        through: i64,
        limit: usize,
    ) -> Result<Vec<Event>> {
        self.inner
            .store
            .lock()
            .await
            .read_events(after, limit, Some(through))
    }

    pub(crate) async fn replay_rule_event_action(
        &self,
        principal: &str,
        state: &RuleStateView,
        revision: i64,
        event_seq: i64,
    ) -> Result<Option<eliot_store::RuleEventAdmission>> {
        self.inner
            .store
            .lock()
            .await
            .replay_rule_event_action(principal, state, revision, event_seq)
    }

    pub(crate) fn rule_firings_open(&self) -> bool {
        self.inner.mode.load(Ordering::SeqCst) == MODE_OPEN
    }

    pub(crate) async fn advance_rule_cursor(
        &self,
        principal: &str,
        state: &RuleStateView,
        through: i64,
        outcome: eliot_store::RuleCursorOutcome,
    ) -> Result<RuleStateView> {
        let change = {
            let mut store = self.inner.store.lock().await;
            let change = store.advance_rule_cursor(principal, state, through, outcome, now_ms())?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        Ok(change.value)
    }

    pub(crate) async fn recover_rule_children(&self, limit: usize) -> Result<()> {
        let mut after = None;
        loop {
            let children = {
                let store = self.inner.store.lock().await;
                store.recover_rule_children(after.as_deref(), limit)?
            };
            if children.is_empty() {
                break;
            }
            for admission in children {
                after = Some(admission.command.id.clone());
                self.schedule_rule_admission(&admission);
            }
        }
        Ok(())
    }

    async fn command_get(
        &self,
        params: RpcParams<'_, eliot_core::api::CommandGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::Command>> {
        let request: CommandGetRequest = params.decode()?;
        request.validate()?;
        if let Principal::Run { run_command_id, .. } = principal
            && request.id.as_str() != run_command_id.as_str()
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Run credentials are scoped to their own command",
            ));
        }
        let id = request.id.as_str();
        let mut command = {
            let store = self.inner.store.lock().await;
            let mut command = store.get_command(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("command {id} was not found"))
            })?;
            hierarchy::authorize_command_read(&store, principal, &command)?;
            // Historical configuration from the command's exact retained
            // generation and revision, never the current overlay.
            command.config = store.command_config_view(&command)?;
            command
        };
        self.adjust_command_for_read(&mut command);
        RpcReply::encode(command)
            .map_err(|error| Error::new(ErrorCode::Internal, format!("encode command: {error}")))
    }

    fn adjust_command_for_read(&self, command: &mut Command) {
        if command.state.is_terminal() {
            self.clear_unknown_id(&command.id);
        } else if command.state == CommandState::Unknown {
            command.turn_id = None;
        } else if let Some(cause) = self.unknown_cause(&command.id) {
            command.state = CommandState::Unknown;
            command.outcome = Some(json!({"code": "unknown", "cause": cause}));
            command.turn_id = None;
        }
        if command.verb == "send"
            && let Some(args) = command.args.as_object_mut()
            && (args.get("inline_digest").and_then(Value::as_bool) == Some(true)
                || (args.get("notice_kind").and_then(Value::as_str) == Some("mail")
                    && args
                        .get("text")
                        .and_then(Value::as_str)
                        .is_some_and(|text| text.starts_with("Eliot completion digest "))))
        {
            args.remove("inline_digest");
            args.insert(
                "text".to_owned(),
                Value::String("[redacted: inline mail]".to_owned()),
            );
            args.insert("redacted".to_owned(), Value::Bool(true));
        }
    }

    async fn agent_discover(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentDiscoverRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::DiscoverPage>> {
        require_owner(principal)?;
        let request: AgentDiscoverRequest = params.decode()?;
        request.validate()?;
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down and rejects new discovery",
            ));
        }
        let mut profile = self.resolve_profile_cached(&request.profile)?;
        let harness = profile
            .get("harness")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Error::new(ErrorCode::ProfileError, "resolved profile has no harness")
            })?;
        if request
            .harness
            .as_deref()
            .is_some_and(|name| name != harness)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness does not match the selected profile",
            ));
        }
        let candidate = crate::adhoc::resolve_profile_command(
            &request.profile,
            harness,
            profile.get("cmd").and_then(Value::as_str),
        )
        .await?;
        crate::adhoc::write_profile_command_snapshot(&mut profile, candidate)?;
        crate::config::capture_observation_store_inputs(
            &mut profile,
            self.inner.stand_store_root.as_deref(),
        )?;
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down and rejects new discovery",
            ));
        }
        let raw = self
            .inner
            .plugin_host
            .discover(
                profile,
                request.native_scope,
                request.cursor,
                request.archived,
                request.limit,
            )
            .await?;
        let page: DiscoverPage = serde_json::from_value(raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "plugin returned an invalid discovery page",
            )
        })?;
        RpcReply::encode(page)
            .map_err(|_| Error::new(ErrorCode::Internal, "discovery page could not be encoded"))
    }

    /// Fleet heavy-work readback over a window: closed `activity.heavy`
    /// episodes per Agent with totals, newest episodes first. The Owner reads
    /// every Agent; an Agent principal reads itself or one scope-authorized
    /// Agent, exactly like the other Agent reads.
    async fn observe_heavy(
        &self,
        params: RpcParams<'_, eliot_core::api::ObserveHeavyRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ObserveHeavyResponse>> {
        let request: ObserveHeavyRequest = params.decode()?;
        request.validate()?;
        let filter: Option<Vec<String>> = match principal {
            Principal::Owner => request.agent.clone().map(|agent| vec![agent]),
            Principal::Agent { id, .. } => {
                if let Some(target) = request.agent.as_deref() {
                    let store = self.inner.store.lock().await;
                    hierarchy::authorize_agent_read(&store, principal, target, request.generation)?;
                    Some(vec![target.to_owned()])
                } else {
                    Some(vec![id.clone()])
                }
            }
            Principal::Run { .. }
            | Principal::ProjectRule { .. }
            | Principal::RemoteManager(_)
            | Principal::MemoryInference { .. }
            | Principal::Attempt(..)
            | Principal::Swarm(_) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "heavy work needs the owner or an Agent principal",
                ));
            }
        };
        let window_secs = request.effective_window_secs();
        let since =
            now_ms().saturating_sub(i64::try_from(window_secs).unwrap_or(0).saturating_mul(1000));
        let (rows, truncated) = {
            let store = self.inner.store.lock().await;
            store.heavy_episodes(
                filter.as_deref(),
                request.generation,
                since,
                eliot_core::api::MAX_HEAVY_EPISODES,
            )?
        };
        let mut by_agent: HashMap<String, Vec<HeavyEpisodeView>> = HashMap::new();
        for row in rows {
            match HeavyEpisodeView::from_record(&row.agent, row.generation, &row.data) {
                Ok(view) => by_agent.entry(row.agent).or_default().push(view),
                Err(_) => {
                    return Err(Error::new(
                        ErrorCode::Internal,
                        "heavy episode journal is malformed",
                    ));
                }
            }
        }
        let mut agents = Vec::new();
        for (agent, mut episodes) in by_agent {
            episodes.sort_by(|left, right| {
                right
                    .ended_at
                    .cmp(&left.ended_at)
                    .then(right.started_at.cmp(&left.started_at))
            });
            let mut total_duration_ms: u64 = 0;
            let mut total_cpu_ms: u64 = 0;
            let mut peak_rss_bytes: u64 = 0;
            for episode in &episodes {
                total_duration_ms = total_duration_ms
                    .saturating_add(u64::try_from(episode.duration_ms).unwrap_or(0));
                total_cpu_ms =
                    total_cpu_ms.saturating_add(u64::try_from(episode.cpu_ms).unwrap_or(0));
                peak_rss_bytes = peak_rss_bytes.max(episode.peak_rss_bytes);
            }
            agents.push(HeavyAgentTotals {
                agent,
                episodes,
                total_duration_ms,
                total_cpu_ms,
                peak_rss_bytes,
            });
        }
        agents.sort_by(|left, right| left.agent.cmp(&right.agent));
        let response = ObserveHeavyResponse {
            window_secs,
            since,
            agents,
            truncated,
        };
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "heavy work is invalid"))?;
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "heavy work could not be encoded"))
    }

    /// Read-only harness installation and self-check report per harness: the
    /// installed probe facts plus the single durable self-check fact (the
    /// installed version and when that version last passed, #932 item 3),
    /// with the doc section and the last `harness_contract_mismatch` seen.
    /// Recording a changed installed version marks it "not checked"; a new
    /// version is never refused. Owner only, like `harness.list`; starts no
    /// model turn and performs no inference.
    async fn harness_doctor(
        &self,
        params: RpcParams<'_, eliot_core::api::HarnessDoctorRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::HarnessDoctorResponse>> {
        require_owner(principal)?;
        let request: HarnessDoctorRequest = params.decode()?;
        request.validate()?;
        let mut probes = Vec::new();
        for harness in eliot_core::api::harness::SUPPORTED_HARNESSES {
            probes.push((
                *harness,
                crate::adhoc::harness_installation_async(harness).await,
            ));
        }
        let missing_commands = crate::config::missing_profile_commands(&self.inner.data_root);
        let profile_command_issues = self.profile_command_issues(missing_commands, &probes);
        let store = self.inner.store.lock().await;
        let mut harnesses = Vec::new();
        for (harness, entry) in &probes {
            let installed = entry
                .get("installed")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let version = entry
                .get("version")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let row = store.get_harness_check(harness)?.filter(|row| {
                version
                    .as_deref()
                    .zip(row.installed_version.as_deref())
                    .is_some_and(|(actual, recorded)| {
                        eliot_core::same_harness_version(harness, actual, recorded)
                    })
            });
            let checked = row.as_ref().filter(|row| row.version_checked());
            let check_outcome = row
                .as_ref()
                .map_or(HarnessCheckOutcome::NotChecked, |row| row.checked_outcome());
            let check_agent = version
                .as_deref()
                .map(|version| store.active_harness_check_agent(harness, version))
                .transpose()?
                .flatten();
            let contract_mismatch = store
                .latest_event_data("harness_contract_mismatch")?
                .and_then(|data| doctor_mismatch_text(&data));
            harnesses.push(DoctorHarnessEntry {
                harness: (*harness).to_owned(),
                installed,
                executable: serde_json::from_value(entry["executable"].clone()).ok(),
                launch_capabilities: version
                    .as_ref()
                    .and(HarnessCapabilities::of(harness).launch_capabilities),
                version,
                check_outcome,
                checked_version: checked.and_then(|row| row.checked_version.clone()),
                checked_at: checked.map(|row| row.checked_at),
                check_profile: checked
                    .and_then(|row| row.check_profile.clone())
                    .filter(|profile| !profile.is_empty()),
                check_agent,
                not_checked_reason: if checked.is_none() && installed {
                    Some(
                        row.as_ref()
                            .and_then(|row| row.not_checked_reason.clone())
                            .unwrap_or_else(|| eliot_core::NOT_CHECKED_NEW_VERSION.to_owned()),
                    )
                } else {
                    None
                },
                failure_step: checked.and_then(|row| row.failure_step.clone()),
                failure_error: checked.and_then(|row| row.failure_error.clone()),
                doc_section: eliot_core::harness_doc_section(harness).to_owned(),
                contract_mismatch,
            });
        }
        let (
            profile_first_calls,
            profile_first_calls_truncated,
            profile_native_child_usage,
            profile_native_child_usage_truncated,
        ) = store.doctor_usage_summaries()?;
        let workflow = store.current_workflow_policy().and_then(|policy| {
            let revision = policy.workflow_rev;
            let required = store.required_task_checks_for_workflow(revision)?;
            Ok(crate::automation::FolderTaskChecks { revision, required })
        });
        drop(store);
        let data_root = self.inner.data_root.clone();
        let secret_policy = self.secret_policy_snapshot();
        let (
            (owner_rules_drift, owner_rules_check_unavailable),
            project_checks,
            folder_compatibility,
        ) = tokio::task::spawn_blocking(move || {
            let owner_rules = match owner_rules_doctor::check(&data_root) {
                Ok(files) => (files, false),
                Err(_) => (Vec::new(), true),
            };
            let project_checks = match crate::config::load_project_registration_config(&data_root) {
                Ok(projects) => {
                    let registered = projects.len();
                    let mut unconfigured_projects: Vec<_> = projects
                        .into_iter()
                        .filter(|project| {
                            project
                                .policy
                                .as_ref()
                                .and_then(|policy| policy.check.as_ref())
                                .is_none()
                        })
                        .map(|project| project.id)
                        .collect();
                    let configured = registered - unconfigured_projects.len();
                    unconfigured_projects.sort_unstable();
                    unconfigured_projects
                        .truncate(eliot_core::api::MAX_UNCONFIGURED_PROJECT_CHECKS);
                    ProjectCheckConfiguration::Available {
                        registered,
                        configured,
                        unconfigured_projects,
                    }
                }
                Err(_) => ProjectCheckConfiguration::Unavailable,
            };
            let workflow = workflow.map_err(|error| error.sanitized(&secret_policy));
            let folders = crate::automation::folder_compatibility(&data_root, &workflow)
                .unwrap_or_else(|error| eliot_core::api::FolderCompatibility::Unavailable {
                    reason: *error.sanitized(&secret_policy).message,
                });
            (owner_rules, project_checks, folders)
        })
        .await
        .unwrap_or_else(|_| {
            (
                (Vec::new(), true),
                ProjectCheckConfiguration::Unavailable,
                eliot_core::api::FolderCompatibility::Unavailable {
                    reason: "The configuration inspection did not finish".to_owned(),
                },
            )
        });
        let response = HarnessDoctorResponse {
            rpc_latency: Some(self.inner.rpc_latencies.report()),
            harnesses,
            profile_command_issues,
            profile_first_calls,
            profile_first_calls_truncated,
            profile_native_child_usage,
            profile_native_child_usage_truncated,
            goal_check_deadlines: self.goal_check_deadlines().await?,
            attention_thresholds: Some(self.attention_thresholds().await?),
            owner_rules_drift,
            owner_rules_check_unavailable,
            project_checks: Some(project_checks),
            folder_compatibility: Some(folder_compatibility),
        };
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "harness doctor is invalid"))?;
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "harness doctor could not be encoded"))
    }

    async fn agent_history(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentHistoryRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ObservationPage>> {
        require_owner(principal)?;
        let request: AgentHistoryRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let generation = request.generation;
        let query = ObservationQuery {
            source: request.source,
            view: request.view,
            turn_id: request.turn_id,
            cursor: request.cursor,
            limit: request.limit,
        };
        query.validate()?;

        let agent = {
            let store = self.inner.store.lock().await;
            store.get_agent(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?
        };
        if generation.is_some_and(|generation| generation != agent.generation) {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "native history is bound to the current observer generation",
            ));
        }
        if !agent.observe_only || agent.own_identity {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "native history requires an external observer without control identity",
            ));
        }
        let native_scope = agent
            .native_scope
            .as_deref()
            .filter(|scope| !scope.is_empty())
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Agent has no native scope"))?;
        let native_ref = agent
            .native_ref
            .as_deref()
            .filter(|native_ref| !native_ref.is_empty())
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Agent has no native reference"))?;

        if agent.origin == AgentOrigin::Native
            && let Some(message) =
                HarnessCapabilities::of(&agent.harness).native_child_history_refusal
        {
            return Err(Error::new(ErrorCode::Unsupported, message));
        }

        // This is a private native read. It is deliberately not reduced, stored,
        // published, or used to settle a command or input acknowledgement.
        //
        // The native subject projection was already read at attach and is
        // retained with the applied attach outcome. When the live observer
        // reader has lapsed, `source=native, view=subject` is still served from
        // that retained metadata; turns/items keep requiring the live reader,
        // and a later detach still fences every read.
        let raw = match self
            .inner
            .plugin_host
            .snapshot_observer(
                &agent,
                serde_json::to_value(&query).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "observation query could not be encoded",
                    )
                })?,
            )
            .await
        {
            Ok(raw) => raw,
            Err(error)
                if query.source == "native"
                    && query.view == "subject"
                    && query.cursor.is_none()
                    && query.turn_id.is_none() =>
            {
                match self.retained_observe_subject_page(&agent).await? {
                    Some(raw) => raw,
                    None => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
        let object = raw.as_object().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "observation page is not an object",
            )
        })?;
        const PAGE_FIELDS: &[&str] = &[
            "agent_id",
            "generation",
            "native_scope",
            "native_ref",
            "source",
            "view",
            "entries",
            "next_cursor",
            "coverage",
        ];
        if object
            .keys()
            .any(|key| !PAGE_FIELDS.contains(&key.as_str()))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "observation page contains unexpected fields",
            ));
        }
        let page: ObservationPage = serde_json::from_value(raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "plugin returned an invalid observation page",
            )
        })?;
        page.validate()?;
        if page.agent_id != agent.id
            || page.generation != agent.generation
            || page.native_scope != native_scope
            || page.native_ref != native_ref
            || page.source != query.source
            || page.view != query.view
            || page.entries.len() > query.limit
            || !page.coverage.is_object()
            || page
                .next_cursor
                .as_deref()
                .is_some_and(|cursor| query.cursor.as_deref() == Some(cursor))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "observation page does not match its subject or query",
            ));
        }
        if serde_json::to_vec(&page)
            .map_err(|_| Error::new(ErrorCode::Internal, "observation page could not be encoded"))?
            .len()
            > MAX_OBSERVATION_PAGE_BYTES
        {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "observation page exceeds its byte bound",
            ));
        }
        let mut value = RpcReply::encode(page).map_err(|_| {
            Error::new(ErrorCode::Internal, "observation page could not be encoded")
        })?;
        self.redact_native_value(value.as_value_mut());
        Ok(value)
    }

    /// Native subject page from the retained applied attach outcome.
    ///
    /// Returns `None` when the current generation has no applied attach with
    /// subject metadata (including after a later detach), so the caller keeps
    /// the original live-reader error and the detach fence stands.
    async fn retained_observe_subject_page(&self, agent: &Agent) -> Result<Option<Value>> {
        let subject = {
            let store = self.inner.store.lock().await;
            store.retained_observe_subject(&agent.id, agent.generation)?
        };
        let Some(subject) = subject else {
            return Ok(None);
        };
        let page = ObservationPage {
            agent_id: agent.id.clone(),
            generation: agent.generation,
            native_scope: agent.native_scope.clone().unwrap_or_default(),
            native_ref: agent.native_ref.clone().unwrap_or_default(),
            source: "native".to_owned(),
            view: "subject".to_owned(),
            entries: vec![subject],
            next_cursor: None,
            coverage: json!({"kind": "native_metadata", "complete": true, "live": false}),
        };
        page.validate()?;
        serde_json::to_value(page)
            .map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "retained observation page could not be encoded",
                )
            })
            .map(Some)
    }

    async fn agent_get(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentGetResponse>> {
        let request: AgentGetRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let (
            agent,
            source_states,
            observer_active,
            provider_hold,
            native_notice,
            instruction_delivery,
            owner_rules_delivery,
            last_control_failure,
            last_resume_failure,
            first_owner_message,
            default_goal_objective,
        ) = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, None)?;
            let agent = store.get_agent(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?;
            let last_control_failure = match store.latest_owner_control_failure(&agent)? {
                Some(command) => {
                    match hierarchy::authorize_command_read(&store, principal, &command) {
                        Ok(()) => Some(eliot_core::api::AgentControlFailure::from_command(
                            &command,
                        )?),
                        Err(error) if error.code == ErrorCode::NotAllowed => None,
                        Err(error) => return Err(error),
                    }
                }
                None => None,
            };
            let last_resume_failure = match store.latest_owner_resume_failure(&agent)? {
                Some(command) => {
                    match hierarchy::authorize_command_read(&store, principal, &command) {
                        Ok(()) => {
                            Some(eliot_core::api::AgentResumeFailure::from_command(&command)?)
                        }
                        Err(error) if error.code == ErrorCode::NotAllowed => None,
                        Err(error) => return Err(error),
                    }
                }
                None => None,
            };
            let first_owner_message = match store.first_owner_message_command(id)? {
                Some(command) => {
                    match hierarchy::authorize_command_read(&store, principal, &command) {
                        Ok(()) => {
                            eliot_store::input_before_owner_rules(&command).map(str::to_owned)
                        }
                        Err(error) if error.code == ErrorCode::NotAllowed => None,
                        Err(error) => return Err(error),
                    }
                }
                None => None,
            };
            let (_, default_goal_objective) = task_card::goal_projection(&store, &agent)?;
            let (provider_hold, native_notice) = store.agent_status_projection(&agent)?;
            let instruction_delivery = store.get_agent_instruction_delivery(id)?;
            let owner_rules_delivery = store.get_agent_owner_rules_delivery(id)?;
            let mut source_states = store.list_source_states(id, agent.generation)?;
            if let Some(workspace) = store.get_workspace(id)?
                && workspace.target_generation != agent.generation
            {
                source_states.extend(store.list_source_states(id, workspace.target_generation)?);
            }
            let observer_active =
                agent.observe_only && store.observer_active(&agent.id, agent.generation)?;
            let mut agent = agent;
            agent.state = store.agent_input_state(&agent)?;
            (
                agent,
                source_states,
                observer_active,
                provider_hold,
                native_notice,
                instruction_delivery,
                owner_rules_delivery,
                last_control_failure,
                last_resume_failure,
                first_owner_message,
                default_goal_objective,
            )
        };
        let live_presence = if agent.observe_only {
            self.inner
                .plugin_host
                .observes_generation(&agent.id, agent.generation)
        } else {
            self.inner
                .plugin_host
                .controls_generation(&agent.id, agent.generation)
        };
        let state_requires_presence =
            matches!(
                agent.state,
                AgentState::Idle | AgentState::Busy | AgentState::Waiting
            ) || (agent.observe_only && agent.state == AgentState::Unknown && observer_active);
        if state_requires_presence && !live_presence {
            return Err(Error::new(
                ErrorCode::Unknown,
                "persisted Agent state has no live source owner",
            ));
        }
        let observation = self.observation_view(&agent).await;
        let source_states = source_states
            .into_iter()
            .map(|value| {
                serde_json::from_value::<SourceState>(value)
                    .map_err(|_| Error::new(ErrorCode::Internal, "source state view is invalid"))
            })
            .collect::<Result<Vec<_>>>()?;
        let session_usage = self.session_usage(&agent).await?;
        let (heavy, work) = self.advisory_agent_readbacks(&agent).await;
        // Current model/effort overlay for `swarm show`: the latest
        // retained revision with its effective values plus the original
        // frozen profile values and provenance. `profile` repeats the
        // retained requested name, `profile_inherited` repeats the
        // launch-time freeze decision (verbatim parent-snapshot reuse),
        // and `provenance` distinguishes a direct `configure` from a
        // `resume` generation's `inherited_from` row. Absent when no
        // overlay ever applied to this generation.
        let (config, pending_background_wake) = {
            let store = self.inner.store.lock().await;
            let pending_background_wake =
                store.pending_background_wake(&agent.id, agent.generation)?;
            let overlay = store.get_agent_config_current(&agent.id, agent.generation)?;
            let profile_inherited = agent.profile_inherited;
            let config = overlay.map(|overlay| AgentConfigView {
                revision: overlay.revision,
                application: overlay.application.clone(),
                provenance: overlay.provenance.clone(),
                profile: agent.profile.clone(),
                profile_inherited,
                requested_model: overlay.requested_model.clone(),
                requested_effort: overlay.requested_effort.clone(),
                model: overlay.model.clone(),
                effort: overlay.effort.clone(),
                original_model: agent
                    .profile_snapshot
                    .get("model")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
                original_effort: agent
                    .profile_snapshot
                    .get("effort")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
            });
            (config, pending_background_wake)
        };
        let work_truth = {
            let store = self.inner.store.lock().await;
            store
                .agent_work_truth(&agent.id, agent.generation)
                .unwrap_or(None)
        };
        let mut response = AgentGetResponse {
            agent,
            observation,
            source_states,
            session_usage,
            config,
            heavy,
            work,
            provider_hold,
            native_notice,
            instruction_delivery,
            owner_rules_delivery,
            pending_background_wake,
            last_control_failure,
            last_resume_failure,
            work_truth,
            first_owner_message,
            default_goal_objective,
        };
        display_agent_get_response(&mut response);
        let mut value = RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "Agent view could not be encoded"))?;
        if let Some(message) = value.as_value_mut().get_mut("first_owner_message") {
            self.redact_native_value(message);
        }
        Ok(value)
    }

    async fn session_usage(&self, agent: &Agent) -> Result<Option<SessionUsage>> {
        if let Some(usage) = self
            .inner
            .monitoring
            .live_session_usage(&agent.id, agent.generation)
        {
            return Ok(Some(usage));
        }
        let store = self.inner.store.lock().await;
        store.get_session_usage(&agent.id, agent.generation)
    }

    /// Heavy-process and work readbacks are advisory: a degraded
    /// journal yields `None` instead of failing the Agent view.
    async fn advisory_agent_readbacks(
        &self,
        agent: &Agent,
    ) -> (Option<HeavySummaryView>, Option<WorkSummaryView>) {
        let store = self.inner.store.lock().await;
        (
            store
                .heavy_rollup(&agent.id, agent.generation)
                .unwrap_or(None),
            store
                .work_summary(
                    &agent.id,
                    agent.generation,
                    agent.workspace.as_deref(),
                    agent.active_turn.as_deref(),
                )
                .ok(),
        )
    }

    async fn observation_view(&self, agent: &Agent) -> ObservationView {
        match self.inner.monitoring.view(agent).await {
            Ok(value) => value,
            Err(error) => ObservationView::unavailable(error.code.as_str().to_owned()),
        }
    }

    async fn agent_processes(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentProcessesRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentProcessesResponse>> {
        let request: AgentProcessesRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let generation = request.generation;
        let scope = request.effective_scope();
        let after = request.cursor()?;
        let limit = request.limit;
        let (generation, mut processes, child_counts) = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, generation)?;
            let agent = store.get_agent(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?;
            let workspace = if scope == "workspace" {
                store.get_workspace(id)?
            } else {
                None
            };
            let generation = match generation {
                Some(generation) => generation,
                None if scope == "workspace" => {
                    workspace
                        .as_ref()
                        .ok_or_else(|| {
                            Error::new(ErrorCode::NotFound, "Agent has no managed workspace")
                        })?
                        .target_generation
                }
                None => agent.generation,
            };
            if generation > agent.generation
                && (scope != "workspace"
                    || workspace.as_ref().map(|row| row.target_generation) != Some(generation))
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "process generation does not exist",
                ));
            }
            if scope == "workspace" {
                hierarchy::authorize_agent_read(&store, principal, id, Some(generation))?;
            }
            if let Some(cursor) = &after {
                cursor.validate_binding(id, generation, scope)?;
            }
            let owner = format!("{scope}:{id}#{generation}");
            (
                generation,
                store.list_processes(
                    &owner,
                    after.as_ref().map(|cursor| &cursor.identity),
                    limit,
                )?,
                store.child_process_counts(&owner)?,
            )
        };
        self.inner
            .monitoring
            .refresh_process_timestamps(id, generation, scope, &mut processes);
        let next = processes
            .last()
            .map(|process| {
                ProcessPageCursor {
                    agent: id.to_owned(),
                    generation,
                    scope: scope.to_owned(),
                    identity: process.identity.clone(),
                }
                .encode()
            })
            .transpose()?;
        RpcReply::encode(AgentProcessesResponse {
            agent: id.to_owned(),
            generation,
            processes,
            next,
            scope: (scope == "workspace").then(|| scope.to_owned()),
            child_counts: Some(child_counts),
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "process page could not be encoded"))
    }

    async fn agent_git(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentGitRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentGitResponse>> {
        let request: AgentGitRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let expected = request.generation;
        let agent = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, expected)?;
            store.get_agent(id)?
        }
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {id} was not found")))?;
        if expected.is_some_and(|generation| generation != agent.generation) {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "Git view requires the current Agent generation",
            ));
        }
        let git = match self.inner.monitoring.git_view(&agent).await {
            Ok(value) => value,
            Err(error) => GitView::unavailable(error.code.as_str().to_owned()),
        };
        RpcReply::encode(AgentGitResponse {
            agent: agent.id,
            generation: agent.generation,
            git,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "Git view could not be encoded"))
    }

    async fn agent_edits(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentEditsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentEditsResponse>> {
        let request: AgentEditsRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let generation = request.generation;
        let after = request.after.as_deref();
        let limit = request.limit;
        let (generation, edits) = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, generation)?;
            let agent = store.get_agent(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?;
            let generation = generation.unwrap_or(agent.generation);
            if generation > agent.generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "edit generation does not exist",
                ));
            }
            (
                generation,
                store.list_agent_edits(id, generation, after, limit)?,
            )
        };
        let next = edits.last().map(|edit| edit.path.clone());
        RpcReply::encode(AgentEditsResponse {
            agent: id.to_owned(),
            generation,
            edits,
            next,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "edit page could not be encoded"))
    }

    async fn agent_stats(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentStatsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentStatsResponse>> {
        let request: AgentStatsRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let expected = request.generation;
        let agent = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, expected)?;
            store.get_agent(id)?
        }
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {id} was not found")))?;
        if expected.is_some_and(|generation| generation != agent.generation) {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "stats require the current Agent generation",
            ));
        }
        let observation = self.observation_view(&agent).await;
        let session_usage = self.session_usage(&agent).await?;
        let (heavy, work) = self.advisory_agent_readbacks(&agent).await;
        RpcReply::encode(AgentStatsResponse {
            agent: agent.id,
            generation: agent.generation,
            observation,
            session_usage,
            heavy,
            work,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "stats view could not be encoded"))
    }

    /// Bounded usage totals with explicit coverage over one Agent, project
    /// or tree scope. The Owner reads every retained generation in scope;
    /// an Agent principal reads only the pairs its frozen control scope
    /// allows, exactly like the other Agent reads. Scope expansion reuses
    /// the Store hierarchy bound; truncation and retention coverage stay
    /// explicit so a partial subtotal never presents as complete.
    async fn usage_summary(
        &self,
        params: RpcParams<'_, eliot_core::api::UsageSummaryRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::UsageSummaryResponse>> {
        let request: UsageSummaryRequest = params.decode()?;
        request.validate()?;
        let response = {
            let store = self.inner.store.lock().await;
            store.ensure_committed_reads()?;
            let resolved = store.resolve_usage_scope(&request)?;
            let truncated = resolved.truncated;
            let (pairs, agents_included) = match principal {
                Principal::Owner => (resolved.pairs, resolved.agents_included),
                Principal::Agent { id, .. } => {
                    if let Some(target) = request.agent.as_deref() {
                        hierarchy::authorize_agent_read(
                            &store,
                            principal,
                            target,
                            request.generation,
                        )?;
                    } else if let Some(root) = request.root.as_deref() {
                        hierarchy::authorize_agent_read(&store, principal, root, None)?;
                    }
                    let caller = store.get_agent(id)?.ok_or_else(|| {
                        Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
                    })?;
                    let mut pairs = Vec::new();
                    let mut agents = HashSet::new();
                    for (num, generation) in resolved.pairs.iter().copied() {
                        let target = format!("a{num}");
                        if target == *id || store.agent_in_scope(&caller, &target)? {
                            agents.insert(num);
                            pairs.push((num, generation));
                        }
                    }
                    (pairs, agents.len())
                }
                Principal::Run { .. }
                | Principal::ProjectRule { .. }
                | Principal::RemoteManager(_)
                | Principal::MemoryInference { .. }
                | Principal::Attempt(..)
                | Principal::Swarm(_) => {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "usage summary needs the owner or an Agent principal",
                    ));
                }
            };
            let key = UsageSummaryCacheKey {
                agent: request.agent.clone(),
                generation: request.generation,
                project: request.project.clone(),
                root: request.root.clone(),
                pairs,
                agents_included,
                truncated,
            };
            let revision = store.usage_revision()?;
            let cached = self
                .inner
                .usage_summary_cache
                .lock_recover()
                .get(&key, revision);
            if let Some(response) = cached {
                response
            } else {
                let response = store.summarize_usage(
                    UsageScopeView {
                        agent: request.agent.clone(),
                        generation: request.generation,
                        project: request.project.clone(),
                        root: request.root.clone(),
                    },
                    &key.pairs,
                    key.agents_included,
                    key.truncated,
                )?;
                request
                    .validate_response(&response)
                    .map_err(|_| Error::new(ErrorCode::Internal, "usage summary is invalid"))?;
                let after = store.usage_revision()?;
                if after == revision {
                    self.inner.usage_summary_cache.lock_recover().insert(
                        key,
                        revision,
                        response.clone(),
                    );
                }
                response
            }
        };
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "usage summary is invalid"))?;
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "usage summary could not be encoded"))
    }

    fn read_agent_list_page_from_store(
        store: &eliot_store::Store,
        agent_caller: Option<&str>,
        filter: &AgentListFilter,
        after: Option<&str>,
        limit: usize,
        now: i64,
    ) -> Result<eliot_store::AgentListPage> {
        match agent_caller {
            None => store.list_agent_summaries(filter, after, limit, now),
            Some(id) => {
                let caller = store.get_agent(id)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
                })?;
                store.list_agent_summaries_scoped(&caller, filter, after, limit, now)
            }
        }
    }

    async fn agent_list(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentListResponse>> {
        let request: AgentListRequest = params.decode()?;
        request.validate()?;
        let agent_caller = match principal {
            Principal::Owner => None,
            Principal::Agent { id, .. } => Some(id.clone()),
            Principal::Run { .. }
            | Principal::MemoryInference { .. }
            | Principal::RemoteManager(_)
            | Principal::Attempt(..)
            | Principal::Swarm(_) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "this principal cannot list Agents",
                ));
            }
            Principal::ProjectRule { .. } => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "project rule authority cannot list Agents",
                ));
            }
        };
        let filter = AgentListFilter {
            archived: request.archived,
            order: request.order,
            state: request.state,
            states: request.states.clone(),
            project: request.project.clone(),
            project_scope: request.project_scope.clone(),
            harness: request.harness.clone(),
            parent: request.parent.clone(),
            root: request.root.clone(),
            query: request.query.clone(),
        };
        let limit = request.limit;
        let observations = request.observations;
        let after = request.after.clone();
        let page = if !observations {
            let permit = self
                .inner
                .agent_list_readers
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Error::new(ErrorCode::Unavailable, "agent list readers are closed"))?;
            let readers = Arc::clone(&self.inner.projection_readers);
            let filter_clone = filter.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                readers.read(|store| {
                    Self::read_agent_list_page_from_store(
                        store,
                        agent_caller.as_deref(),
                        &filter_clone,
                        after.as_deref(),
                        limit,
                        now_ms(),
                    )
                })
            })
            .await
            .map_err(|_| Error::new(ErrorCode::Internal, "agent list reader failed"))??
        } else {
            let store = self.inner.store.lock().await;
            Self::read_agent_list_page_from_store(
                &store,
                agent_caller.as_deref(),
                &filter,
                after.as_deref(),
                limit,
                now_ms(),
            )?
        };
        if !observations {
            return RpcReply::encode(AgentListResponse {
                state_totals: page.state_totals,
                agents: page
                    .summaries
                    .into_iter()
                    .map(display_agent_summary)
                    .map(|summary| AgentListRow {
                        summary,
                        observation: None,
                    })
                    .collect(),
                next: page.next,
                total: page.total,
                truncated: page.truncated,
            })
            .map_err(|_| Error::new(ErrorCode::Internal, "Agent list could not be encoded"));
        }
        let revision = if request.states.is_some() && matches!(principal, Principal::Owner) {
            self.inner.store.lock().await.projection_revision().ok()
        } else {
            None
        };
        let cached = self
            .inner
            .fleet_observations
            .lock_recover()
            .as_ref()
            .filter(|cache| Some(cache.revision) == revision)
            .map(|cache| Arc::clone(&cache.facts))
            .unwrap_or_default();
        let reused = !cached.is_empty();
        let mut observed = self
            .agent_list_observations(
                page.summaries.clone(),
                request.order,
                page.truncated,
                cached,
            )
            .await?;
        if let Some(revision) = revision {
            let current = self.inner.store.lock().await.projection_revision().ok();
            if current == Some(revision) {
                *self.inner.fleet_observations.lock_recover() = Some(FleetObservationCache {
                    revision,
                    facts: Arc::new(std::mem::take(&mut observed.facts)),
                });
            } else if reused {
                // A write raced a cached page. Fall through to snapshots so
                // the normal generation checks run against current rows.
                observed = self
                    .agent_list_observations(
                        page.summaries,
                        request.order,
                        page.truncated,
                        Arc::default(),
                    )
                    .await?;
            }
        }
        let mut response = RpcReply::encode(AgentListResponse {
            state_totals: page.state_totals,
            agents: Vec::new(),
            next: observed.next,
            total: page.total,
            truncated: observed.truncated,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "Agent list could not be encoded"))?;
        response.as_value_mut()["agents"] = Value::Array(observed.rows);
        Ok(response)
    }

    /// Read observations in small ordered batches on the existing bounded
    /// reader pool. Each batch rechecks the Agent and generation captured by
    /// the summary page, and the wire byte limit still selects the same prefix.
    async fn agent_list_observations(
        &self,
        summaries: Vec<AgentSummary>,
        order: eliot_core::api::AgentListOrder,
        truncated: bool,
        cached: Arc<FleetObservationFacts>,
    ) -> Result<ObservedFleetPage> {
        use futures_util::{StreamExt, stream};

        let mut summaries = summaries.into_iter();
        let batches = std::iter::from_fn(move || {
            let batch: Vec<_> = summaries.by_ref().take(8).collect();
            (!batch.is_empty()).then_some(batch)
        });
        let reads = stream::iter(batches)
            .map(|batch| {
                let cached = Arc::clone(&cached);
                async move {
                    let permit = self
                        .inner
                        .agent_list_readers
                        .clone()
                        .acquire_owned()
                        .await
                        .map_err(|_| {
                            Error::new(ErrorCode::Unavailable, "agent list readers are closed")
                        })?;
                    let readers = Arc::clone(&self.inner.projection_readers);
                    let monitoring = self.inner.monitoring.clone();
                    let mut read = tokio::task::JoinSet::new();
                    read.spawn_blocking(move || {
                        let _permit = permit;
                        let all_cached = batch
                            .iter()
                            .all(|summary| fleet_observation(&cached, summary).is_some());
                        if all_cached {
                            Ok(Self::render_fleet_batch(
                                &monitoring,
                                None,
                                &cached,
                                batch,
                                order,
                            ))
                        } else {
                            readers.read(|store| {
                                Ok(Self::render_fleet_batch(
                                    &monitoring,
                                    Some(store),
                                    &cached,
                                    batch,
                                    order,
                                ))
                            })
                        }
                    });
                    read.join_next()
                        .await
                        .and_then(std::result::Result::ok)
                        .ok_or_else(|| {
                            Error::new(ErrorCode::Internal, "agent list reader failed")
                        })?
                }
            })
            .buffered(4);
        futures_util::pin_mut!(reads);
        let mut page = ObservedFleetPage {
            rows: Vec::new(),
            next: None,
            truncated,
            facts: HashMap::new(),
        };
        let mut encoded_bytes = 0_usize;
        'page: while let Some(batch) = reads.next().await {
            for entry in batch? {
                let entry = entry?;
                // Keep at most one bounded page plus its first excluded row.
                if entry.bytes <= EVENT_RESPONSE_ENTRIES_MAX_BYTES
                    && let Some(facts) = entry.facts
                {
                    page.facts.insert(facts.id.clone(), facts);
                }
                if encoded_bytes.saturating_add(entry.bytes + 1) > EVENT_RESPONSE_ENTRIES_MAX_BYTES
                {
                    if page.rows.is_empty() {
                        return Err(Error::new(
                            ErrorCode::FrameTooLarge,
                            "Agent observation exceeds the page byte limit",
                        ));
                    }
                    page.truncated = true;
                    break 'page;
                }
                encoded_bytes += entry.bytes + 1;
                page.next = Some(entry.cursor);
                page.rows.push(entry.value);
            }
        }
        Ok(page)
    }

    fn render_fleet_batch(
        monitoring: &Monitoring,
        store: Option<&eliot_store::Store>,
        cached: &FleetObservationFacts,
        batch: Vec<AgentSummary>,
        order: eliot_core::api::AgentListOrder,
    ) -> Vec<Result<EncodedFleetRow>> {
        batch
            .into_iter()
            .map(|summary| Self::observe_agent_list_row(monitoring, store, cached, summary, order))
            .collect()
    }

    fn observe_agent_list_row(
        monitoring: &Monitoring,
        store: Option<&eliot_store::Store>,
        cached: &FleetObservationFacts,
        summary: AgentSummary,
        order: eliot_core::api::AgentListOrder,
    ) -> Result<EncodedFleetRow> {
        let facts = if let Some(facts) = fleet_observation(cached, &summary) {
            Ok(Arc::clone(facts))
        } else {
            let store = store
                .ok_or_else(|| Error::new(ErrorCode::Internal, "missing Agent list snapshot"))?;
            let agent = store.get_agent(&summary.id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    format!("Agent {} was not found", summary.id),
                )
            })?;
            if agent.generation != summary.generation {
                Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "Agent generation changed",
                ))
            } else {
                Monitoring::read_observation_facts(store, &agent).map(Arc::new)
            }
        };
        let mut observation = match &facts {
            Ok(facts) => monitoring.render_observation(facts),
            Err(error) => ObservationView::unavailable(error.code.as_str().to_owned()),
        };
        let retained = facts.ok().filter(|facts| facts.cacheable(&observation));
        display_observation(&mut observation);
        let row = AgentListRow {
            summary: display_agent_summary(summary),
            observation: Some(observation),
        };
        let bytes = serde_json::to_vec(&row)
            .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode Agent observation"))?
            .len();
        let cursor = match order {
            eliot_core::api::AgentListOrder::Id => row.summary.id.clone(),
            eliot_core::api::AgentListOrder::Recent => {
                eliot_core::api::encode_recent_cursor(&row.summary.id, row.summary.updated_at)
            }
        };
        let value = serde_json::to_value(row)
            .map_err(|_| Error::new(ErrorCode::Internal, "Agent list could not be encoded"))?;
        Ok(EncodedFleetRow {
            value,
            bytes,
            cursor,
            facts: retained,
        })
    }

    async fn agent_result(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentResultRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentResultResponse>> {
        let request: AgentResultRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let mut response = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, request.generation)?;
            let agent = store.get_agent(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?;
            let self_generation = match principal {
                Principal::Agent {
                    id: caller_id,
                    generation,
                } if caller_id == id => Some(*generation),
                _ => None,
            };
            let generation_filter = request.generation.or(self_generation);
            let generation = generation_filter.unwrap_or(agent.generation);
            if let Some(before) = &request.before
                && (before.generation > generation
                    || generation_filter.is_some_and(|filter| before.generation != filter))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "result cursor generation is outside the requested generation scope",
                ));
            }
            store.agent_result_page(&agent, generation_filter, &request)?
        };
        self.mask_unknown_turns(id, &mut response.turns).await?;
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "agent.result response is invalid"))?;
        if let Some(turn) = response.turns.first()
            && turn.state == eliot_core::TurnState::Completed
        {
            self.note_child_result_read(principal, id, turn.generation, &turn.turn_id)
                .await;
        }
        RpcReply::encode(response).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "agent.result response could not be encoded",
            )
        })
    }

    async fn turn_get(
        &self,
        params: RpcParams<'_, eliot_core::api::TurnGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::Turn>> {
        let request: TurnGetRequest = params.decode()?;
        request.validate()?;
        let agent = request.agent.as_str();
        let generation = request.generation;
        let turn_id = request.turn_id.as_str();
        let mut turn = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, agent, Some(generation))?;
            let agent_row = store.get_agent(agent)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found"))
            })?;
            let mut turn = store.get_turn(agent, generation, turn_id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("turn {turn_id} was not found"))
            })?;
            // Historical configuration from the turn's exact retained
            // generation and revision, never the current overlay.
            store.fill_turn_readback(&agent_row, &mut turn)?;
            turn
        };
        self.mask_unknown_turns(agent, std::slice::from_mut(&mut turn))
            .await?;
        RpcReply::encode(turn)
            .map_err(|error| Error::new(ErrorCode::Internal, format!("encode turn: {error}")))
    }

    /// Variable scopes an Agent can read (global plus its own project), so
    /// its event filter sees those Agent-less `var.changed` facts. Other
    /// principals keep the plain filter: the owner reads every event
    /// unfiltered.
    async fn readable_var_scopes(&self, principal: &Principal) -> Result<HashSet<String>> {
        let Principal::Agent { id, .. } = principal else {
            return Ok(HashSet::new());
        };
        let mut scopes = HashSet::from([eliot_core::api::VarScope::Global.encoded()]);
        if let Some(agent) = self.inner.store.lock().await.get_agent(id)? {
            scopes.insert(
                eliot_core::api::VarScope::Project(agent.project_scope().to_owned()).encoded(),
            );
        }
        Ok(scopes)
    }

    async fn events_bounds(
        &self,
        params: RpcParams<'_, eliot_core::api::EventsBoundsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::EventsBoundsResponse>> {
        let request: EventsBoundsRequest = params.decode()?;
        request.validate()?;
        let mut filter = authorize_event_filter(request.filter, principal)?;
        filter.var_scopes = self.readable_var_scopes(principal).await?;
        let store = self.inner.store.lock().await;
        let bounds = EventsBoundsResponse {
            pruned_through: filter.replay_floor(&store)?,
            hi: store.high_water()?,
        };
        bounds.validate()?;
        RpcReply::encode(bounds)
            .map_err(|_| Error::new(ErrorCode::Internal, "event bounds could not be encoded"))
    }

    async fn events_read(
        &self,
        params: RpcParams<'_, eliot_core::api::EventsReadRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::EventsReadResponse>> {
        let request: EventsReadRequest = params.decode()?;
        request.validate()?;
        let mut filter = authorize_event_filter(request.filter, principal)?;
        filter.var_scopes = self.readable_var_scopes(principal).await?;
        let (events, next, high_water, truncated, _) = self
            .read_filtered(
                request.after,
                request.limit,
                None,
                EVENT_RESPONSE_ENTRIES_MAX_BYTES,
                &filter,
            )
            .await?;
        RpcReply::encode(EventsReadResponse {
            events,
            next,
            high_water,
            truncated,
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "events.read response could not be encoded",
            )
        })
    }

    async fn events_subscribe(
        &self,
        params: RpcParams<'_, eliot_core::api::EventsSubscribeRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::EventsSubscribeResponse>> {
        let request: EventsSubscribeRequest = params.decode()?;
        request.validate()?;
        let limit = request.limit;
        let wait_ms = request.wait_ms.min(LIVE_WAIT_MAX_MS);
        let mut filter = authorize_event_filter(request.filter, principal)?;
        filter.var_scopes = self.readable_var_scopes(principal).await?;

        // Subscribe before reading high-water so commits are either replayed or buffered.
        let mut receiver = self.inner.bus.subscribe();
        let (mut events, mut cursor, mut high_water, mut truncated, mut encoded_bytes) = self
            .read_filtered(
                request.after,
                limit,
                None,
                EVENT_RESPONSE_ENTRIES_MAX_BYTES,
                &filter,
            )
            .await?;
        let mut lagged = false;

        if wait_ms > 0 && events.len() < limit && !truncated {
            let deadline = Instant::now() + Duration::from_millis(wait_ms);
            while events.len() < limit && !truncated {
                match timeout_at(deadline, receiver.recv()).await {
                    Ok(Ok(event)) => {
                        if event.seq <= cursor {
                            continue;
                        }
                        let remaining = limit - events.len();
                        let remaining_bytes =
                            EVENT_RESPONSE_ENTRIES_MAX_BYTES.saturating_sub(encoded_bytes);
                        let replay = self
                            .read_filtered(
                                cursor,
                                remaining,
                                Some(event.seq),
                                remaining_bytes,
                                &filter,
                            )
                            .await?;
                        events.extend(replay.0);
                        cursor = replay.1;
                        high_water = high_water.max(event.seq).max(replay.2);
                        encoded_bytes = encoded_bytes.saturating_add(replay.4);
                        truncated |= replay.3;
                    }
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                        lagged = true;
                        let remaining = limit - events.len();
                        let remaining_bytes =
                            EVENT_RESPONSE_ENTRIES_MAX_BYTES.saturating_sub(encoded_bytes);
                        let replay = self
                            .read_filtered(cursor, remaining, None, remaining_bytes, &filter)
                            .await?;
                        events.extend(replay.0);
                        cursor = replay.1;
                        high_water = high_water.max(replay.2);
                        truncated |= replay.3;
                        break;
                    }
                    Ok(Err(broadcast::error::RecvError::Closed)) => {
                        return Err(Error::new(ErrorCode::Unavailable, "event bus is closed"));
                    }
                    Err(_) => break,
                }
            }
        }
        RpcReply::encode(EventsSubscribeResponse {
            events,
            next: cursor,
            high_water,
            lagged,
            truncated,
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "events.subscribe response could not be encoded",
            )
        })
    }

    async fn swarm_wait(
        &self,
        params: RpcParams<'_, eliot_core::api::SwarmWaitRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::SwarmWaitResponse>> {
        let request: SwarmWaitRequest = params.decode()?;
        request.validate()?;
        match principal {
            Principal::Owner | Principal::Agent { .. } => {}
            Principal::Run { .. }
            | Principal::MemoryInference { .. }
            | Principal::RemoteManager(_)
            | Principal::Attempt(..)
            | Principal::Swarm(_) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "this principal cannot wait on tasks",
                ));
            }
            Principal::ProjectRule { .. } => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "project rule authority cannot wait on tasks",
                ));
            }
        }
        if request.total() > MAX_SWARM_WAIT_TARGETS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "wait requires 1..=256 captured entries",
            ));
        }
        // `mailbox` also ends the wait on new mail for the calling Agent; the
        // owner has no mailbox to watch.
        let mailbox = match (request.mailbox, principal) {
            (false, _) => None,
            (true, Principal::Agent { id, .. }) => Some(id.as_str()),
            (true, _) => {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "mailbox wait needs an Agent caller",
                ));
            }
        };
        let mode = request.mode.as_str();
        let mut poll = self.long_poll(request.wait_ms);
        // Only deliveries admitted after the first snapshot end a mailbox
        // wait: the watermark never drops on acknowledgement.
        let mut mail_base: Option<i64> = None;
        loop {
            let mut snapshot = self.wait_snapshot(&request, principal, mailbox).await?;
            if let Some(current) = snapshot.mail_current {
                snapshot.mail_arrived = current > *mail_base.get_or_insert(current);
            }
            if snapshot.mail_arrived
                || Self::wait_mode_completed(mode, &snapshot.results)
                || !poll.wake(|event| snapshot.watches(event)).await?
            {
                let mut results = snapshot.results;
                self.attach_wait_facts(&mut results, principal).await;
                return Self::encode_wait(
                    &request,
                    results,
                    !snapshot.mail_arrived,
                    snapshot.mail_arrived,
                );
            }
        }
    }

    /// Start a long-poll for `swarm.wait`, `mail.inbox` or `var.get`. It
    /// subscribes before the caller's first snapshot, so a commit racing
    /// that snapshot is either in it or buffered on the bus. The wait is
    /// clamped to `MAX_SWARM_WAIT_MS`, like `events.subscribe`.
    fn long_poll(&self, wait_ms: u64) -> LongPoll {
        LongPoll {
            receiver: self.inner.bus.subscribe(),
            deadline: Instant::now() + Duration::from_millis(wait_ms.min(MAX_SWARM_WAIT_MS)),
        }
    }

    fn wait_mode_completed(mode: &str, results: &[WaitEntryResult]) -> bool {
        match mode {
            "all" => results.iter().all(WaitEntryResult::is_terminal),
            _ => results.iter().any(WaitEntryResult::is_terminal),
        }
    }

    fn encode_wait(
        request: &SwarmWaitRequest,
        results: Vec<WaitEntryResult>,
        timed_out: bool,
        mail_wake: bool,
    ) -> Result<RpcReply<SwarmWaitResponse>> {
        let completed = Self::wait_mode_completed(request.mode.as_str(), &results);
        let response = SwarmWaitResponse {
            mode: request.mode.clone(),
            completed,
            timed_out: timed_out && !completed,
            mail_wake,
            results,
        };
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "swarm.wait response is invalid"))?;
        RpcReply::encode(response).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "swarm.wait response could not be encoded",
            )
        })
    }

    /// Snapshot every frozen entry under one Store lock: authorize and read
    /// each command and bound turn, mask unknown turns, then encode bounded
    /// retained `final_text` for completed turns within the frame budget.
    /// `mailbox` names the calling Agent whose delivery watermark is read;
    /// the caller keeps the baseline across snapshots.
    async fn wait_snapshot(
        &self,
        request: &SwarmWaitRequest,
        principal: &Principal,
        mailbox: Option<&str>,
    ) -> Result<WaitSnapshot> {
        let marks = self.wait_unknown_marks().await;
        let store = self.inner.store.lock().await;
        Self::wait_snapshot_locked(
            &store,
            request,
            principal,
            mailbox,
            WaitScope::default(),
            &marks,
        )
    }

    /// Capture the in-memory unknown marks before terminal-cache eviction:
    /// an uncertainty check must still see a marker whose command already
    /// settled, mirroring the old per-entry order (check first, evict while
    /// masking). Masking uses the post-clear ids, also like before. Taken
    /// before the snapshot's Store guard, so the guarded part never awaits.
    async fn wait_unknown_marks(&self) -> UnknownMarks {
        let causes = self.inner.unknown_causes.lock_recover().clone();
        self.clear_terminal_unknown_cache().await;
        UnknownMarks {
            causes,
            memory: self.unknown_ids(),
        }
    }

    /// Snapshot every frozen entry inside the caller's Store guard with
    /// optional registration-time masking, delivery-time recipient scope
    /// checking and fair water-fill excerpt budgeting ([`WaitScope`]).
    /// Out-of-recipient-scope entries keep their status only, with no turn
    /// identity or `final_text` excerpt. Synchronous, so a caller can keep
    /// the same guard through a write that depends on the authorization.
    fn wait_snapshot_locked(
        store: &eliot_store::Store,
        request: &SwarmWaitRequest,
        principal: &Principal,
        mailbox: Option<&str>,
        scope: WaitScope<'_>,
        marks: &UnknownMarks,
    ) -> Result<WaitSnapshot> {
        let WaitScope {
            hidden,
            excerpt_recipient,
            fair_budget,
        } = scope;
        let unknown_causes = &marks.causes;
        let recipient_principal = match excerpt_recipient {
            Some(recipient_id) => store
                .get_agent(recipient_id)?
                .map(|agent| Principal::Agent {
                    id: agent.id,
                    generation: agent.generation,
                }),
            None => None,
        };
        let mut pending: Vec<PendingEntry> = Vec::with_capacity(request.total());
        let mut bounds: Vec<BoundTurn> = Vec::new();
        let mut watch_agents: HashSet<String> = HashSet::new();
        let watch_commands: HashSet<String> = request.commands.iter().cloned().collect();
        let leaf_entry = |kind: &'static str, id: String, leaf: String| PendingEntry {
            kind,
            id,
            leaf,
            bound: None,
            command_unknown: false,
            excerpt_allowed: false,
            branch: Ok(None),
        };
        for (idx, id) in request.commands.iter().enumerate() {
            if hidden.is_some_and(|mask| mask.get(idx).copied().unwrap_or(false)) {
                pending.push(leaf_entry("command", id.clone(), "not_visible".to_owned()));
                continue;
            }
            let command = match store.get_command(id)? {
                Some(command) => command,
                None => {
                    pending.push(leaf_entry("command", id.clone(), "not_found".to_owned()));
                    continue;
                }
            };
            if let Err(error) =
                crate::router::hierarchy::authorize_command_read(store, principal, &command)
            {
                if error.code == ErrorCode::NotAllowed {
                    pending.push(leaf_entry("command", id.clone(), "not_visible".to_owned()));
                    continue;
                }
                return Err(error);
            }
            if let Some(target) = command.target.as_deref() {
                watch_agents.insert(target.to_owned());
            }
            let mut excerpt_allowed = match excerpt_recipient {
                None => true,
                Some(_) => recipient_principal.as_ref().is_some_and(|rp| {
                    crate::router::hierarchy::authorize_command_read(store, rp, &command).is_ok()
                }),
            };
            // Uncertain commands are terminal unknown, never still running.
            // This mirrors the command readback masking without mutating the
            // row.
            let command_unknown =
                command.state == CommandState::Unknown || unknown_causes.contains_key(&command.id);
            if let (Some(target), Some(generation), Some(turn_id)) = (
                command.target.as_deref(),
                command.generation,
                command.turn_id.as_deref(),
            ) {
                if let Err(error) = crate::router::hierarchy::authorize_agent_read(
                    store,
                    principal,
                    target,
                    Some(generation),
                ) {
                    if error.code == ErrorCode::NotAllowed {
                        pending.push(leaf_entry(
                            "command",
                            id.clone(),
                            if command_unknown {
                                "unknown".to_owned()
                            } else {
                                "not_visible".to_owned()
                            },
                        ));
                        continue;
                    }
                    return Err(error);
                }
                if excerpt_recipient.is_some() {
                    excerpt_allowed = excerpt_allowed
                        && recipient_principal.as_ref().is_some_and(|rp| {
                            crate::router::hierarchy::authorize_agent_read(
                                store,
                                rp,
                                target,
                                Some(generation),
                            )
                            .is_ok()
                        });
                }
                match store.get_turn(target, generation, turn_id)? {
                    Some(turn) => {
                        watch_agents.insert(target.to_owned());
                        bounds.push(BoundTurn {
                            agent: target.to_owned(),
                            generation,
                            turn_id: turn_id.to_owned(),
                            turn,
                        });
                        pending.push(PendingEntry {
                            kind: "command",
                            id: id.clone(),
                            leaf: String::new(),
                            bound: Some(bounds.len() - 1),
                            command_unknown,
                            excerpt_allowed,
                            branch: Ok(None),
                        });
                    }
                    // A command bound to a missing turn reads unknown, never
                    // still running.
                    None => pending.push(leaf_entry("command", id.clone(), "unknown".to_owned())),
                }
                continue;
            }
            let mut entry = leaf_entry(
                "command",
                id.clone(),
                if command_unknown {
                    "unknown".to_owned()
                } else {
                    match command.state {
                        CommandState::Applied => "succeeded",
                        CommandState::Rejected | CommandState::Failed => "failed",
                        CommandState::Cancelled => "interrupted",
                        CommandState::Unknown => "unknown",
                        CommandState::Accepted
                        | CommandState::Queued
                        | CommandState::Dispatched => "still_running",
                    }
                    .to_owned()
                },
            );
            let generation = match command.verb.as_str() {
                "launch" => Some(1),
                "send" => command.generation.or(command.expected_generation),
                _ => None,
            };
            if excerpt_allowed
                && let (Some(target), Some(generation)) = (command.target.as_deref(), generation)
                && hierarchy::authorize_agent_read(store, principal, target, Some(generation))
                    .is_ok()
                && (excerpt_recipient.is_none()
                    || recipient_principal.as_ref().is_some_and(|rp| {
                        hierarchy::authorize_agent_read(store, rp, target, Some(generation)).is_ok()
                    }))
            {
                entry.branch = store.child_worktree_branch(target, generation);
            }
            pending.push(entry);
        }
        for (t_idx, turn_ref) in request.turns.iter().enumerate() {
            let id = turn_ref.canonical_id();
            let idx = request.commands.len() + t_idx;
            if hidden.is_some_and(|mask| mask.get(idx).copied().unwrap_or(false)) {
                pending.push(leaf_entry("turn", id, "not_visible".to_owned()));
                continue;
            }
            if let Err(error) = crate::router::hierarchy::authorize_agent_read(
                store,
                principal,
                &turn_ref.agent,
                Some(turn_ref.generation),
            ) {
                if error.code == ErrorCode::NotAllowed {
                    pending.push(leaf_entry("turn", id, "not_visible".to_owned()));
                    continue;
                }
                return Err(error);
            }
            let excerpt_allowed = match excerpt_recipient {
                None => true,
                Some(_) => recipient_principal.as_ref().is_some_and(|rp| {
                    crate::router::hierarchy::authorize_agent_read(
                        store,
                        rp,
                        &turn_ref.agent,
                        Some(turn_ref.generation),
                    )
                    .is_ok()
                }),
            };
            match store.get_turn(&turn_ref.agent, turn_ref.generation, &turn_ref.turn_id)? {
                Some(turn) => {
                    watch_agents.insert(turn_ref.agent.clone());
                    bounds.push(BoundTurn {
                        agent: turn_ref.agent.clone(),
                        generation: turn_ref.generation,
                        turn_id: turn_ref.turn_id.clone(),
                        turn,
                    });
                    pending.push(PendingEntry {
                        kind: "turn",
                        id,
                        leaf: String::new(),
                        bound: Some(bounds.len() - 1),
                        command_unknown: false,
                        excerpt_allowed,
                        branch: Ok(None),
                    });
                }
                None => pending.push(leaf_entry("turn", id, "not_found".to_owned())),
            }
        }
        // Mask turns whose commands never proved native completion, in the
        // same lock as the reads above.
        let mut groups: HashMap<(String, i64), Vec<String>> = HashMap::new();
        for bound in &bounds {
            groups
                .entry((bound.agent.clone(), bound.generation))
                .or_default()
                .push(bound.turn_id.clone());
        }
        for ((agent, generation), turn_ids) in &groups {
            let masked =
                store.turns_with_unknown_commands(agent, *generation, turn_ids, &marks.memory)?;
            for bound in bounds.iter_mut() {
                if bound.agent == *agent
                    && bound.generation == *generation
                    && masked.contains(&bound.turn_id)
                {
                    bound.turn.state = TurnState::Unknown;
                    bound.turn.status = None;
                }
            }
        }
        let mail_current = match mailbox {
            Some(_) => Some(store.mail_mailbox_high_water(&principal_name(principal), None)?),
            None => None,
        };
        let fair_cap = if fair_budget {
            let text_lens: Vec<usize> = pending
                .iter()
                .filter_map(|entry| {
                    if !entry.excerpt_allowed {
                        return None;
                    }
                    let bound = &bounds[entry.bound?];
                    if bound.turn.state != TurnState::Completed {
                        return None;
                    }
                    let text = bound.turn.final_text.as_deref()?;
                    (!text.is_empty()).then_some(text.len().min(MAX_WAIT_FINAL_TEXT_BYTES))
                })
                .collect();
            if text_lens.is_empty() {
                usize::MAX
            } else {
                fair_excerpt_cap(&text_lens, MAX_WAIT_FRAME_BYTES)
            }
        } else {
            0
        };
        // Bounded retained `final_text` for completed bound turns within one
        // response frame budget. A withheld tail marks `truncated` without its
        // body. Entries outside recipient scope emit status-only results.
        let mut remaining = MAX_WAIT_FRAME_BYTES;
        let mut results = Vec::with_capacity(pending.len());
        for entry in pending {
            let Some(index) = entry.bound else {
                results.push(
                    WaitEntryResult::new(entry.kind, entry.id, entry.leaf)
                        .with_branch(entry.branch),
                );
                continue;
            };
            let bound = &bounds[index];
            let status = if entry.command_unknown {
                "unknown".to_owned()
            } else {
                Self::turn_entry_status(&bound.turn).to_owned()
            };
            if !entry.excerpt_allowed {
                results.push(WaitEntryResult::new(entry.kind, entry.id, status));
                continue;
            }
            let mut result = WaitEntryResult::new(entry.kind, entry.id, status)
                .with_turn(bound.agent.clone(), bound.generation, bound.turn_id.clone())
                .with_branch(store.child_worktree_branch(&bound.agent, bound.generation));
            result.resolution_source = bound.turn.resolution_source;
            if bound.turn.state == TurnState::Completed
                && let Some(text) = bound.turn.final_text.as_deref()
            {
                let budget = if fair_budget { fair_cap } else { remaining };
                result = result.with_final_text(text, budget);
                if !fair_budget {
                    remaining -= result.final_text.as_ref().map_or(0, String::len);
                }
            }
            results.push(result);
        }
        Ok(WaitSnapshot {
            results,
            watch_agents,
            watch_commands,
            mailbox: mailbox.map(str::to_owned),
            mail_current,
            mail_arrived: false,
        })
    }
    fn turn_entry_status(turn: &Turn) -> &'static str {
        match turn.state {
            TurnState::Running => "still_running",
            TurnState::Unknown => "unknown",
            TurnState::Completed => {
                let outcome = turn
                    .outcome
                    .unwrap_or_else(|| TurnOutcome::classify_legacy_status(turn.status.as_deref()));
                match turn
                    .resolution_source
                    .map_or(outcome, |source| source.reported_outcome(outcome))
                {
                    TurnOutcome::Success => "succeeded",
                    TurnOutcome::Failure => "failed",
                    TurnOutcome::Interrupted => "interrupted",
                    TurnOutcome::Unknown => "unknown",
                }
            }
        }
    }

    async fn read_filtered(
        &self,
        after: i64,
        limit: usize,
        through: Option<i64>,
        byte_budget: usize,
        filter: &EventFilter,
    ) -> Result<(Vec<Event>, i64, i64, bool, usize)> {
        if after < 0 || limit == 0 || limit > PAGE_MAX {
            return Err(Error::new(ErrorCode::Invalid, "invalid event query bounds"));
        }
        let byte_budget = byte_budget.min(EVENT_RESPONSE_ENTRIES_MAX_BYTES);
        let (events, cursor, high_water, encoded_bytes) = {
            let store = self.inner.store.lock().await;
            let high_water = match through {
                Some(bound) => bound,
                None => store.high_water()?,
            };
            if high_water < after {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "event cursor is above the high-water mark",
                ));
            }
            filter.require_replay_cursor(&store, after)?;
            let mut cursor = after;
            let mut scanned = 0;
            let mut events = Vec::new();
            let mut encoded_bytes = 0_usize;
            let mut byte_limited = false;
            if !filter.agents.is_empty() {
                // Named Agents read through the `(agent, seq)` index, so the
                // per-call bound counts matched rows and other Agents' traffic
                // costs nothing. A noncanonical id matches no row.
                let agents: Vec<i64> = filter
                    .agents
                    .iter()
                    .filter_map(|agent| eliot_core::parse_agent_id(agent).ok())
                    .collect();
                let kinds: Vec<&str> = filter.kinds.iter().map(String::as_str).collect();
                let sources: Vec<&str> = filter.sources.iter().map(String::as_str).collect();
                let var_scopes: Vec<&str> = filter.var_scopes.iter().map(String::as_str).collect();
                while cursor < high_water && events.len() < limit {
                    let page = store.read_agent_events(
                        &agents,
                        &kinds,
                        &sources,
                        &var_scopes,
                        cursor,
                        high_water,
                        limit - events.len(),
                    )?;
                    if page.is_empty() {
                        cursor = high_water;
                        break;
                    }
                    for event in page {
                        let cost = encoded_event_cost(&event)?;
                        if encoded_bytes.saturating_add(cost) > byte_budget {
                            byte_limited = true;
                            break;
                        }
                        encoded_bytes += cost;
                        cursor = event.seq;
                        events.push(event);
                    }
                    if byte_limited {
                        break;
                    }
                }
            }
            while filter.agents.is_empty()
                && cursor < high_water
                && events.len() < limit
                && scanned < EVENT_SCAN_MAX
            {
                let page_limit = (EVENT_SCAN_MAX - scanned).clamp(1, 256);
                let page = store.read_retained_events(cursor, page_limit, Some(high_water))?;
                if page.is_empty() {
                    cursor = high_water;
                    break;
                }
                for event in &page {
                    scanned += 1;
                    if filter.matches(event) {
                        let cost = encoded_event_cost(event)?;
                        if encoded_bytes.saturating_add(cost) > byte_budget {
                            byte_limited = true;
                            break;
                        }
                        encoded_bytes += cost;
                        events.push(event.clone());
                    }
                    cursor = event.seq;
                    if events.len() == limit {
                        break;
                    }
                }
                if byte_limited || events.len() == limit {
                    break;
                }
            }
            (events, cursor, high_water, encoded_bytes)
        };
        let truncated = cursor < high_water;
        Ok((events, cursor, high_water, truncated, encoded_bytes))
    }

    /// Owner-triggered retention pass: reload the daemon retention settings
    /// and run the same bounded epochs as the hourly tick, returning the
    /// pruned counts and the retained-event watermark.
    async fn maintenance_run(
        &self,
        params: RpcParams<'_, eliot_core::api::MaintenanceRunRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::MaintenanceRunResponse>> {
        require_owner(principal)?;
        let request: MaintenanceRunRequest = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        if let Err(error) = self.reconcile_retained_command_evidence(None).await {
            crate::logging::record(
                &policy,
                "daemon.command_evidence_reconciliation_failed",
                &[],
                Some(&error),
            );
        }
        if let Err(error) = self.reconcile_historical_turn_evidence(None).await {
            crate::logging::record(
                &policy,
                "daemon.turn_history_reconciliation_failed",
                &[],
                Some(&error),
            );
        }
        let report = crate::maintenance::run_now(
            &self.inner.store,
            &self.inner.data_root,
            &policy,
            now_ms(),
        )
        .await?;
        let response = MaintenanceRunResponse {
            events_deleted: report.events_deleted,
            pruned_through: report.pruned_through,
            commands_deleted: report.commands_deleted,
            writes_deleted: report.writes_deleted,
            mail_deleted: report.mail_deleted,
            digests_deleted: report.digests_deleted,
            processes_deleted: report.processes_deleted,
        };
        request.validate_response(&response)?;
        RpcReply::encode(response).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "maintenance.run result could not be encoded",
            )
        })
    }

    /// Preview or explicitly purge owner-sent legacy advisory-attention mail.
    async fn maintenance_purge_legacy_attention_advisories(
        &self,
        params: RpcParams<'_, eliot_core::api::MaintenancePurgeLegacyAttentionRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::MaintenancePurgeLegacyAttentionResponse>> {
        require_owner(principal)?;
        let request: MaintenancePurgeLegacyAttentionRequest = params.decode()?;
        request.validate()?;
        let (matching_count, deleted_count) = self
            .inner
            .store
            .lock()
            .await
            .purge_legacy_attention_advisories(request.expected_message_count)?;
        let response = MaintenancePurgeLegacyAttentionResponse {
            matching_count,
            deleted_count,
            applied: request.expected_message_count.is_some(),
        };
        request.validate_response(&response)?;
        RpcReply::encode(response).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "legacy attention advisory purge result could not be encoded",
            )
        })
    }

    pub(super) fn set_previous_crash(&self, crash: Option<CrashMarker>) {
        *self.inner.previous_crash.lock_recover() = crash;
    }

    async fn shutdown(
        &self,
        params: RpcParams<'_, eliot_core::api::DaemonShutdownRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::DaemonShutdownResponse>> {
        require_owner(principal)?;
        let request: DaemonShutdownRequest = params.decode()?;
        request.validate()?;
        let mode = request.mode;
        if matches!(
            mode,
            ShutdownMode::PrepareRestart | ShutdownMode::CancelRestart | ShutdownMode::Restart
        ) {
            return self.restart_shutdown(request, principal).await;
        }
        let id = request.id.to_owned();
        // Drain is a pure read-side report: no effects run before the
        // shutdown-ID claim, so an exact retry replays the retained reply
        // with no duplicate effects to guard.
        let result = if mode == ShutdownMode::Force {
            DaemonShutdownResponse {
                state: CommandState::Dispatched,
                mode,
                blockers: None,
                drain: None,
                store_write_faulted: None,
            }
        } else {
            let (blockers, drain) = self.blockers_and_drain().await?;
            DaemonShutdownResponse {
                state: if blockers.is_empty() {
                    CommandState::Applied
                } else {
                    CommandState::Dispatched
                },
                mode,
                blockers: Some(blockers),
                drain: Some(drain),
                store_write_faulted: None,
            }
        };
        let result = serde_json::to_value(result)
            .map_err(|_| Error::new(ErrorCode::Internal, "shutdown result could not be encoded"))?;
        let write = {
            let mut store = self.inner.store.lock().await;
            if matches!(
                self.inner.mode.load(Ordering::SeqCst),
                MODE_QUIESCE | MODE_RESTART
            ) {
                return Err(Error::new(
                    ErrorCode::OperatorBusy,
                    "a planned restart owns daemon admission",
                ));
            }
            let payload = json!({"mode": mode.as_str()});
            let write = match store.record_write(
                &id,
                &principal_name(principal),
                "daemon.shutdown",
                &payload,
                &result,
                now_ms(),
            ) {
                Ok(write) => Some(write.result),
                Err(_error) if mode == ShutdownMode::Force && store.is_write_faulted() => None,
                Err(error) => return Err(error),
            };
            // Command and rule admissions serialize their final mode check
            // under this same writer guard.
            let _run_workers = self.inner.run_workers.lock_recover();
            self.inner.mode.fetch_max(
                if mode == ShutdownMode::Force {
                    MODE_FORCE
                } else {
                    MODE_DRAIN
                },
                Ordering::SeqCst,
            );
            self.inner.shutdown_ready.store(false, Ordering::SeqCst);
            // The Owner asked: a desktop must not start this daemon again
            // on its own (a crash leaves no marker and is restarted).
            if let Err(error) = crate::platform::data_dir::mark_owner_stop(&self.inner.data_root) {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.owner_stop_mark_failed",
                    &[
                        ("principal", diagnostic_principal(principal).as_str()),
                        ("method", "daemon.shutdown"),
                    ],
                    Some(&error),
                );
            }
            if mode == ShutdownMode::Force {
                self.inner.workspaces.close_startup_admission();
                self.inner.plugin_host.close_startup_admission();
                self.inner.run_cancellation.send_replace(true);
            }
            write
        };
        // Decode the retained receipt, never replace it with the newly computed
        // candidate. A bad receipt must not undo an already admitted shutdown.
        let response = match write {
            Some(value) => serde_json::from_value::<DaemonShutdownResponse>(value).map_err(|_| {
                Error::new(ErrorCode::Internal, "retained shutdown result is invalid")
            }),
            None => Ok(DaemonShutdownResponse {
                state: CommandState::Dispatched,
                mode: ShutdownMode::Force,
                blockers: None,
                drain: None,
                store_write_faulted: Some(true),
            }),
        };
        self.inner.plugin_host.close_discovery_admission();
        self.finish_var_writes().await;
        self.signal_progress();
        RpcReply::encode(response?)
            .map_err(|_| Error::new(ErrorCode::Internal, "shutdown result could not be encoded"))
    }

    fn restart_status(
        &self,
        restart_id: &str,
    ) -> Result<eliot_core::api::DaemonRestartStatusResponse> {
        let lossless = {
            let mut current = self.inner.restart_lease.lock_recover();
            let now = tokio::time::Instant::now();
            let lease = current
                .as_mut()
                .filter(|lease| {
                    self.inner.mode.load(Ordering::SeqCst) == MODE_QUIESCE
                        && lease.id == restart_id
                        && now < lease.expires
                })
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::BadState,
                        "the update admission fence is no longer held",
                    )
                })?;
            lease.refresh(now);
            lease.lossless
        };
        // The readback is advisory. Probe the barrier without holding it
        // across the Store check. The seal reacquires both and rechecks.
        let blocker = if self.inner.restart_writes.try_write().is_err() {
            Some(RESTART_WRITES_BUSY.to_owned())
        } else if let Ok(store) = self.inner.store.try_lock() {
            self.restart_blocker(&store, lossless)?
        } else {
            Some("an admitted Store operation is still running".to_owned())
        };
        Ok(eliot_core::api::DaemonRestartStatusResponse {
            blocker,
            interrupt_settle_seconds: lossless
                .then(|| command_verbs::update_stop_settle_wait().as_secs()),
        })
    }

    fn restart_blocker(
        &self,
        store: &eliot_store::Store,
        lossless: bool,
    ) -> Result<Option<String>> {
        if self.inner.cleanup_worker.lock_recover().is_some() {
            return Ok(Some("admitted cleanup is still running".to_owned()));
        }
        if !store.has_restart_work(lossless)?
            && !self.inner.workspaces.has_owned_processes()
            && !self.inference_workers_active()
            && !self.run_workers_active()
        {
            return Ok(None);
        }
        let commands = store.restart_command_blockers(17)?;
        if commands.is_empty() {
            return Ok(Some("admitted work is still running".to_owned()));
        }
        let mut blockers = commands
            .iter()
            .take(16)
            .map(|command| {
                format!(
                    "{} {} ({}, stage {})",
                    command.verb, command.id, command.state, command.stage
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        if commands.len() > 16 {
            blockers.push_str(", and more");
        }
        let mut report = format!("commands still blocking restart: {blockers}");
        for command in commands.iter().take(16) {
            if !matches!(command.verb.as_str(), "launch" | "resume")
                || !matches!(command.state.as_str(), "accepted" | "queued")
                || !matches!(
                    command.stage.as_str(),
                    "workspace.creating"
                        | "workspace.setup_ready"
                        | "workspace.setup_running"
                        | "workspace.ready"
                )
            {
                continue;
            }
            if let Some(stop) = &command.workspace_stop {
                report.push_str(&format!("\nWorkspace cancellation is in progress. Read its receipt with swarm cmd show {stop}."));
            } else if let Some(agent) = &command.agent {
                report.push_str(&format!("\nWorkspace settlement required. Let {} finish or run swarm stop {agent} to cancel it, then retry the update.", command.id));
            }
        }
        Ok(Some(report))
    }

    async fn restart_shutdown(
        &self,
        request: DaemonShutdownRequest,
        principal: &Principal,
    ) -> Result<RpcReply<DaemonShutdownResponse>> {
        // Older updaters use bound restart attempts as their heartbeat.
        if request.mode == ShutdownMode::Restart
            && let Some(lease) = self.inner.restart_lease.lock_recover().as_mut()
            && request.restart_id.as_deref() == Some(lease.id.as_str())
        {
            lease.refresh(tokio::time::Instant::now());
        }
        // In-flight RPC mutations may write settings as well as the Store.
        // Keep the backup behind their completion boundary.
        let _write_barrier = if request.backup || request.drain_seconds.is_some() {
            Some(
                self.inner
                    .restart_writes
                    .try_write()
                    .map_err(|_| Error::new(ErrorCode::RestartBusy, RESTART_WRITES_BUSY))?,
            )
        } else {
            None
        };
        let mut store = self.inner.store.lock().await;
        let mut lease = self.inner.restart_lease.lock_recover();
        let mode = self.inner.mode.load(Ordering::SeqCst);
        let action = request.mode;
        if action == ShutdownMode::PrepareRestart {
            if mode != MODE_OPEN
                && !(mode == MODE_QUIESCE
                    && lease.as_ref().is_some_and(|lease| lease.id == request.id))
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "daemon admission is already closed",
                ));
            }
        } else if mode != MODE_QUIESCE
            || lease.as_ref().is_none_or(|lease| {
                request.restart_id.as_deref() != Some(lease.id.as_str())
                    || (action == ShutdownMode::Restart
                        && tokio::time::Instant::now() >= lease.expires)
            })
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "the update admission fence is no longer held",
            ));
        }
        let lossless = lease.as_ref().is_some_and(|lease| lease.lossless);
        if action == ShutdownMode::Restart
            && let Some(blocker) = self.restart_blocker(&store, lossless)?
        {
            return Err(Error::new(ErrorCode::RestartBusy, blocker));
        }
        let watchdog = if action == ShutdownMode::Restart {
            Some(self.prepare_restart_exit_watchdog()?)
        } else {
            None
        };
        let result = json!({"state": "applied", "mode": action});
        if request.backup {
            crate::update_backup::create(&self.inner.data_root, &request.id, &store)?;
        }
        let owner = principal_name(principal);
        let mut payload =
            json!({"mode": action, "restart_id": request.restart_id, "backup": request.backup});
        if let Some(seconds) = request.drain_seconds {
            payload["drain_seconds"] = json!(seconds);
        }
        if lossless && action == ShutdownMode::Restart {
            payload["lossless_drain"] = json!(true);
        }
        let outcome = if action == ShutdownMode::Restart {
            store.record_restart_and_seal(
                &request.id,
                &owner,
                &payload,
                &result,
                now_ms(),
                &self.inner.plugin_host.live_source_generations(),
            )
        } else {
            store
                .record_write(
                    &request.id,
                    &owner,
                    "daemon.shutdown",
                    &payload,
                    &result,
                    now_ms(),
                )
                .map(|admission| (admission, Vec::new()))
        };
        let (admission, restart_events) = match outcome {
            Ok(admission) => admission,
            Err(error) => {
                if request.backup
                    && !store.is_write_faulted()
                    && let Err(cleanup) = crate::update_backup::discard_update_backup(
                        &self.inner.data_root,
                        &request.id,
                    )
                {
                    return Err(Error::new(
                        error.code,
                        format!("{}; Store backup cleanup failed: {cleanup}", error.message),
                    ));
                }
                return Err(error);
            }
        };
        self.publish_locked(&restart_events);
        if admission.is_new {
            match action {
                ShutdownMode::PrepareRestart => {
                    let prepared = RestartLease::new(request.id.clone(), request.drain_seconds);
                    let expires = prepared.expires;
                    *lease = Some(prepared);
                    self.inner.mode.store(MODE_QUIESCE, Ordering::SeqCst);
                    let router = self.clone();
                    tokio::spawn(async move {
                        router.expire_restart_lease(&request.id, expires).await;
                    });
                }
                ShutdownMode::CancelRestart => {
                    *lease = None;
                    self.inner.mode.store(MODE_OPEN, Ordering::SeqCst);
                    self.spawn_cancelled_update_recovery(request.restart_id);
                }
                ShutdownMode::Restart => {
                    // A definite pre-seal failure leaves native intake live.
                    // Only publish the cutoff when the restart has committed.
                    self.inner
                        .plugin_host
                        .set_planned_restart_cutoff(&request.id);
                    self.inner.shutdown_ready.store(false, Ordering::SeqCst);
                    self.inner.mode.store(MODE_RESTART, Ordering::SeqCst);
                    *lease = None;
                    if let Some(watchdog) = watchdog {
                        let _ = watchdog.send(());
                    }
                }
                _ => unreachable!("ordinary shutdown handled separately"),
            }
        }
        self.signal_progress();
        RpcReply::from_stored(admission.result)
    }

    async fn expire_restart_lease(&self, id: &str, mut expires: tokio::time::Instant) {
        loop {
            tokio::time::sleep_until(expires).await;
            let mut store = self.inner.store.lock().await;
            let mut current = self.inner.restart_lease.lock_recover();
            if self.inner.mode.load(Ordering::SeqCst) != MODE_QUIESCE {
                return;
            }
            let Some(lease) = current.as_ref().filter(|lease| lease.id == id) else {
                return;
            };
            if tokio::time::Instant::now() < lease.expires {
                expires = lease.expires;
                continue;
            }
            let unpark_error = if lease.lossless {
                match store.expire_parked_restart(id, now_ms()) {
                    Ok(change) => {
                        self.publish_locked(&change.events);
                        change.value
                    }
                    Err(error) => Some(error),
                }
            } else {
                None
            };
            *current = None;
            self.inner.mode.store(MODE_OPEN, Ordering::SeqCst);
            drop(current);
            drop(store);
            self.signal_progress();
            if let Some(error) = unpark_error {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.restart_lease_expired",
                    &[("command_id", id)],
                    Some(&error),
                );
            }
            self.spawn_cancelled_update_recovery(Some(id.to_owned()));
            return;
        }
    }

    fn spawn_cancelled_update_recovery(&self, restart_id: Option<String>) {
        let router = self.clone();
        tokio::spawn(async move {
            router
                .recover_cancelled_update_stops(restart_id.as_deref())
                .await;
        });
    }

    /// A cancelled preparation owns the exact admitted Stops across a lost
    /// updater reply or daemon boot. Normal Stops never enter this recovery.
    async fn recover_cancelled_update_stops(&self, restart_id: Option<&str>) {
        if let Err(error) = self.continue_cancelled_update_stops(restart_id).await {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.cancelled_update_recovery_failed",
                &[],
                Some(&error),
            );
        }
    }

    async fn continue_cancelled_update_stops(&self, restart_id: Option<&str>) -> Result<()> {
        if crate::config::load_daemon_config(&self.inner.data_root)?.on_restart == OnRestart::Hold {
            return Ok(());
        }
        let mut cursor = None;
        let mut held = HashSet::new();
        loop {
            let page = self.inner.store.lock().await.cancelled_update_stops(
                restart_id,
                cursor,
                RESTART_RESUME_BATCH_SIZE,
            )?;
            let Some((last, _)) = page.last() else {
                return Ok(());
            };
            cursor = Some(*last);
            for layer in page.chunk_by(|(left, _), (right, _)| left.0 == right.0) {
                let mut reads = Vec::with_capacity(layer.len());
                for (_, stop) in layer {
                    reads.push(self.continue_cancelled_update_stop(stop, &held));
                }
                let results = futures_util::future::join_all(reads).await;
                for result in results {
                    if let Some(agent) = result? {
                        held.insert(agent);
                    }
                }
            }
        }
    }

    async fn continue_cancelled_update_stop(
        &self,
        stop: &Command,
        held_parents: &HashSet<String>,
    ) -> Result<Option<String>> {
        let (Some(agent), Some(generation)) = (stop.target.as_deref(), stop.expected_generation)
        else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "update Stop scope is missing",
            ));
        };
        let resume_id = stop.args[eliot_core::UPDATE_STOP_RESUME_ARG]
            .as_str()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "update Resume id is missing"))?;
        let mut changed = self.progress_receiver();
        let readback_wait = Duration::from_secs(120);
        let result = async {
            if self
                .inner
                .store
                .lock()
                .await
                .get_agent(agent)?
                .and_then(|current| current.parent)
                .is_some_and(|parent| held_parents.contains(&parent))
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "the interrupted parent still needs recovery",
                ));
            }
            let should_resume = tokio::time::timeout(readback_wait, async {
                loop {
                    let (current, receipt) = {
                        let store = self.inner.store.lock().await;
                        (store.get_agent(agent)?, store.get_command(&stop.id)?)
                    };
                    if current
                        .is_none_or(|current| current.generation != generation || current.archived)
                    {
                        return Ok(false);
                    }
                    let receipt = receipt.ok_or_else(|| {
                        Error::new(
                            ErrorCode::NotFound,
                            "original update Stop receipt is unavailable",
                        )
                    })?;
                    match receipt.state {
                        CommandState::Applied => return Ok(true),
                        CommandState::Rejected | CommandState::Cancelled => return Ok(false),
                        CommandState::Failed => {
                            return Err(Error::new(
                                ErrorCode::BadState,
                                "original update Stop failed",
                            ));
                        }
                        _ => changed.changed().await.map_err(|_| {
                            Error::new(ErrorCode::Unavailable, "update Stop readback closed")
                        })?,
                    }
                }
            })
            .await
            .map_err(|_| {
                Error::new(ErrorCode::Unknown, "the original update Stop is unresolved")
            })??;
            if !should_resume {
                return Ok(());
            }
            tokio::time::timeout(readback_wait, async {
                let mut receipt = self.inner.store.lock().await.get_command(resume_id)?;
                // An older daemon may have admitted this ID with a text continuation.
                if receipt.is_none() {
                    let mut resume = SubmitCommand::new(resume_id, "resume");
                    resume.target = Some(agent.to_owned());
                    resume.expected_generation = Some(generation);
                    resume.args = json!({(eliot_core::CONTINUE_FROM_STOP_ARG): stop.id});
                    let params = serde_json::to_value(resume).map_err(|_| {
                        Error::new(ErrorCode::Internal, "cannot encode update Resume")
                    })?;
                    let submitted =
                        Box::pin(self.submit(&params, &Principal::Owner, "daemon.update_recovery"))
                            .await;
                    receipt = self.inner.store.lock().await.get_command(resume_id)?;
                    if receipt.is_none() {
                        submitted?;
                    }
                }
                loop {
                    let command = receipt.ok_or_else(|| {
                        Error::new(ErrorCode::NotFound, "update Resume receipt is unavailable")
                    })?;
                    if command.verb != "resume"
                        || command.principal != "owner"
                        || command.target.as_deref() != Some(agent)
                        || command.expected_generation != Some(generation)
                    {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "update Resume receipt binding changed",
                        ));
                    }
                    match command.state {
                        CommandState::Applied => return Ok(()),
                        state if state.is_terminal() => {
                            return Err(Error::new(
                                ErrorCode::ResumeRejected,
                                "update Resume did not apply",
                            ));
                        }
                        _ => changed.changed().await.map_err(|_| {
                            Error::new(ErrorCode::Unavailable, "update Resume readback closed")
                        })?,
                    }
                    receipt = self.inner.store.lock().await.get_command(resume_id)?;
                }
            })
            .await
            .map_err(|_| Error::new(ErrorCode::Unknown, "the update Resume is unresolved"))?
        }
        .await;
        let error = match result {
            Ok(()) => {
                self.inner
                    .store
                    .lock()
                    .await
                    .sync_update_stop_wait(&stop.id, None, now_ms())?;
                return Ok(None);
            }
            Err(error) => error,
        };
        let wait = eliot_core::api::OwnerWait {
            reason: format!("Cancelled update could not restore {agent} generation {generation}"),
            next_step: format!(
                "Read the original Stop {} and its custody proof ({}) before continuing.",
                stop.id,
                error.code.as_str()
            ),
            next_at_ms: None,
            owner_action: Some(format!(
                "Run swarm cmd show {}. Preserve the original Runtime and its journal while the outcome is unknown. After Stop is proven, inspect Resume {resume_id} before resuming {agent}.",
                stop.id
            )),
        };
        self.inner
            .store
            .lock()
            .await
            .sync_update_stop_wait(&stop.id, Some(&wait), now_ms())?;
        Ok(Some(agent.to_owned()))
    }

    async fn settle_run_worker_unknown(&self, run_id: &str, cause: &str) {
        let process = crate::scripts::unobserved_process_result(false);
        let outcome = json!({"code":"unknown", "cause":cause, "process":process});
        if self
            .settle(run_id, CommandState::Unknown, Some(outcome))
            .await
            .is_none()
        {
            self.note_unknown_if_uncertain(run_id, cause).await;
        }
    }
    pub(crate) fn schedule_command(&self, id: String, linked_id: Option<String>) {
        tokio::spawn(self.clone().process_command(id, linked_id));
    }

    fn schedule_rule_admission(&self, admission: &eliot_store::Admission) {
        if let Some((id, linked_id)) = rule_admission_dispatch_plan(admission) {
            self.schedule_command(id, linked_id);
        }
    }

    pub(crate) fn run_cancellation_receiver(&self) -> watch::Receiver<bool> {
        self.inner.run_cancellation.subscribe()
    }

    pub(crate) fn secret_policy_snapshot(&self) -> Arc<SecretPolicy> {
        let secrets = self.inner.secrets.lock_recover();
        Arc::new(SecretPolicy::new(secrets.iter()))
    }
    pub(crate) fn script_secret_policy(&self, token: &str) -> Arc<SecretPolicy> {
        let mut secrets = self.inner.secrets.lock_recover().clone();
        secrets.insert(token.to_owned());
        Arc::new(SecretPolicy::new(secrets.iter()))
    }

    pub(crate) async fn verify_run_registration(
        &self,
        registration: &ProjectRegistrationView,
    ) -> Result<()> {
        crate::automation::verify_project_registration(&self.inner.data_root, registration).await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This Router method verifies and returns the frozen owner script command."
    )]
    pub(crate) async fn verify_global_run(
        &self,
        frozen: &FrozenScriptRun,
    ) -> Result<tokio::process::Command> {
        let grant = crate::config::load_automation_config(&self.inner.data_root)?.run;
        let policy = self.secret_policy_snapshot();
        crate::scripts::freeze::verify_global_run(
            frozen,
            &grant,
            &self.inner.data_root,
            policy.as_ref(),
        )
    }

    pub(crate) async fn admit_script_output(
        &self,
        run_id: &str,
        actions: Vec<SubmitCommand>,
        process: ScriptProcessResult,
    ) -> Result<eliot_store::ScriptRunAdmission> {
        let (result, write_faulted) = {
            let mut store = self.inner.store.lock().await;
            let result = if self.inner.mode.load(Ordering::SeqCst) == MODE_FORCE {
                Err(Error::new(
                    ErrorCode::NotAllowed,
                    "force shutdown prevents script output admission",
                ))
            } else {
                store.admit_script_output(run_id, actions, process, now_ms())
            };
            (result, store.is_write_faulted())
        };
        match result {
            Ok(admission) => {
                self.publish_locked(&admission.events);
                if admission.is_new {
                    for child in &admission.children {
                        if matches!(child.state, CommandState::Accepted | CommandState::Queued) {
                            self.schedule_command(child.id.clone(), None);
                        }
                    }
                }
                self.signal_progress();
                Ok(admission)
            }
            Err(error) if write_faulted || error.code == ErrorCode::Unknown => {
                self.note_unknown_if_uncertain(run_id, "script_output_commit_unknown")
                    .await;
                Err(Error::new(
                    ErrorCode::Unknown,
                    "script output admission outcome is unknown",
                ))
            }
            Err(error) => Err(error),
        }
    }
    pub(crate) async fn prepare_script_output(
        &self,
        actions: Vec<SubmitCommand>,
        saved_principal: &SavedRunPrincipal,
        frozen: &FrozenScriptRun,
    ) -> Result<Vec<SubmitCommand>> {
        let SavedRunPrincipal::ProjectRule { registration } = saved_principal else {
            let _ = self.verify_global_run(frozen).await?;
            let mut prepared = Vec::with_capacity(actions.len());
            for action in actions {
                prepared.push(self.prepare_owner_submission(action).await?.request);
            }
            return Ok(prepared);
        };
        let current = self
            .inner
            .store
            .lock()
            .await
            .get_project_registration("owner", &registration.id)?
            .ok_or_else(|| {
                Error::new(ErrorCode::NotAllowed, "Run project registration is absent")
            })?;
        if &current != registration.as_ref() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project registration changed during script execution",
            ));
        }
        let prepared = self
            .prepare_project_rule_submissions(actions, registration)
            .await?;
        Ok(prepared
            .into_iter()
            .map(|submission| submission.request)
            .collect())
    }
    fn redact_native_value(&self, value: &mut Value) {
        let secrets = self
            .inner
            .secrets
            .lock_recover()
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        crate::redaction::redact_outcome(value, &secrets);
    }

    pub(crate) async fn settle(
        &self,
        id: &str,
        state: CommandState,
        outcome: impl Into<SettlementPayload>,
    ) -> Option<Command> {
        let mut outcome = match outcome.into() {
            SettlementPayload::Native(outcome) => outcome,
            SettlementPayload::Git(outcome) => {
                let mut value = serde_json::to_value(outcome)
                    .unwrap_or_else(|_| json!({"code":"git_integrate_result_encode_failed"}));
                self.redact_native_value(&mut value);
                Some(value)
            }
        };
        if let Some(outcome) = outcome.as_mut() {
            let envelope = json!({"command_id": id, "state": state, "outcome": null});
            let overhead = serde_json::to_vec(&envelope)
                .map_or(usize::MAX, |bytes| bytes.len().saturating_sub(4));
            let outcome_budget = MAX_EVENT_BYTES.saturating_sub(overhead);
            crate::redaction::bound_outcome_diagnostics(outcome, outcome_budget);
            eliot_core::bound_script_outcome_stderr(outcome, outcome_budget);
        }
        let persistence_cause = outcome
            .as_ref()
            .and_then(|value| value.get("cause"))
            .and_then(Value::as_str)
            .unwrap_or("store_settlement_failed")
            .to_owned();
        let (result, write_faulted) = {
            let mut store = self.inner.store.lock().await;
            // A source batch may have settled this command after the error
            // handler's initial read. Retain that outcome under the writer lock.
            let result = match store.get_command(id) {
                Ok(Some(command)) if command.state.is_terminal() => Ok(eliot_store::Change {
                    value: command,
                    events: Vec::new(),
                }),
                Ok(_) => store.settle(id, state, outcome, now_ms()),
                Err(error) => Err(error),
            };
            if let Ok(change) = &result {
                self.publish_locked(&change.events);
                for event in &change.events {
                    if event.kind == "command.restart_released"
                        && let Some(command) = event.data["command_id"].as_str()
                    {
                        self.schedule_command(command.to_owned(), None);
                    }
                }
            }
            (result, store.is_write_faulted())
        };
        if let Ok(change) = &result
            && !change.events.is_empty()
        {}
        self.finish_settlement(id, result, write_faulted, &persistence_cause, true)
            .await
    }

    /// Read back generation custody and the captured turn before settling a
    /// dispatched or unknown stop.
    pub(crate) async fn settle_stop_with_proof(
        &self,
        id: &str,
        mut outcome: Value,
    ) -> Option<Command> {
        let envelope = json!({"command_id": id, "state": CommandState::Applied, "outcome": null});
        let overhead =
            serde_json::to_vec(&envelope).map_or(usize::MAX, |bytes| bytes.len().saturating_sub(4));
        let outcome_budget = MAX_EVENT_BYTES.saturating_sub(overhead);
        crate::redaction::bound_outcome_diagnostics(&mut outcome, outcome_budget);
        eliot_core::bound_script_outcome_stderr(&mut outcome, outcome_budget);
        let (result, write_faulted) = {
            let mut store = self.inner.store.lock().await;
            let result = store.settle_stop_after_proven_exit(id, outcome, now_ms());
            if let Ok(change) = &result {
                self.publish_locked(&change.events);
            }
            (result, store.is_write_faulted())
        };
        self.finish_settlement(
            id,
            result,
            write_faulted,
            "stop_process_source_proof_missing",
            true,
        )
        .await
    }

    async fn finish_settlement(
        &self,
        id: &str,
        result: Result<eliot_store::Change<Command>>,
        write_faulted: bool,
        persistence_cause: &str,
        external_effect_may_be_uncertain: bool,
    ) -> Option<Command> {
        match result {
            Ok(change) => {
                if change.value.state.is_terminal() {
                    self.clear_unknown_id(id);
                    if let (Some(agent), Some(generation)) =
                        (change.value.target.as_deref(), change.value.generation)
                    {
                        self.forget_token_if_revoked(agent, generation).await;
                    }
                }
                let command = change.value;
                self.signal_progress();
                Some(command)
            }
            Err(_) => {
                if write_faulted && external_effect_may_be_uncertain {
                    self.note_unknown_if_uncertain(id, persistence_cause).await;
                }
                self.signal_progress();
                None
            }
        }
    }

    async fn forget_token_if_revoked(&self, agent: &str, generation: i64) {
        let token = {
            let store = self.inner.store.lock().await;
            store.get_agent_token(agent, generation)
        };
        if matches!(token, Ok(None)) {
            plugin_host::forget_revoked_agent_token(
                &self.inner.agent_credentials,
                &self.inner.secrets,
                &(agent.to_owned(), generation),
            );
        }
    }

    fn publish_locked(&self, events: &[Event]) {
        self.inner.bus.publish(events);
        self.note_unknown(events);
    }

    /// Remember a durable Unknown observed during admission or readback.
    fn note_unknown_command(&self, command: &Command) {
        if command.state == CommandState::Unknown {
            self.inner
                .unknown_commands
                .lock_recover()
                .insert(command.id.clone());
        }
    }

    pub(crate) fn note_unknown(&self, events: &[Event]) {
        let mut unknown = self.inner.unknown_commands.lock_recover();
        let mut causes = self.inner.unknown_causes.lock_recover();
        for event in events {
            let Some(id) = event.data.get("command_id").and_then(Value::as_str) else {
                continue;
            };
            if event.kind == "command.unknown" {
                unknown.insert(id.to_owned());
            } else if matches!(
                event.kind.as_str(),
                "command.applied"
                    | "command.failed"
                    | "command.rejected"
                    | "command.cancelled"
                    | "command.resolved"
            ) {
                unknown.remove(id);
                causes.remove(id);
            }
        }
    }

    fn note_unknown_id(&self, id: &str, cause: &str) {
        let mut unknown = self.inner.unknown_commands.lock_recover();
        let mut causes = self.inner.unknown_causes.lock_recover();
        unknown.insert(id.to_owned());
        causes.insert(id.to_owned(), cause.to_owned());
    }

    pub(crate) async fn note_unknown_if_uncertain(&self, id: &str, cause: &str) {
        let store = self.inner.store.lock().await;
        match store.get_command(id) {
            Ok(Some(command))
                if matches!(
                    command.state,
                    CommandState::Dispatched | CommandState::Unknown
                ) =>
            {
                self.note_unknown_id(id, cause);
            }
            Err(_) => self.note_unknown_id(id, cause),
            Ok(Some(_)) | Ok(None) => {}
        }
    }

    fn clear_unknown_id(&self, id: &str) {
        let mut unknown = self.inner.unknown_commands.lock_recover();
        let mut causes = self.inner.unknown_causes.lock_recover();
        unknown.remove(id);
        causes.remove(id);
    }

    pub(crate) async fn clear_terminal_unknown_cache(&self) {
        let ids = self.unknown_ids();
        if ids.is_empty() {
            return;
        }
        let terminal = {
            let store = self.inner.store.lock().await;
            ids.into_iter()
                .filter(|id| {
                    store
                        .get_command(id)
                        .ok()
                        .flatten()
                        .is_some_and(|command| command.state.is_terminal())
                })
                .collect::<Vec<_>>()
        };
        for id in terminal {
            self.clear_unknown_id(&id);
        }
    }

    fn unknown_cause(&self, id: &str) -> Option<String> {
        self.inner.unknown_causes.lock_recover().get(id).cloned()
    }

    async fn mask_unknown_turns(&self, agent: &str, turns: &mut [Turn]) -> Result<()> {
        self.clear_terminal_unknown_cache().await;
        if turns.is_empty() {
            return Ok(());
        }
        let memory_unknown = self.unknown_ids();
        let turn_keys = turns
            .iter()
            .map(|turn| (turn.generation, turn.turn_id.clone()))
            .collect::<Vec<_>>();
        let unknown_turns = {
            let store = self.inner.store.lock().await;
            store.turns_with_unknown_commands_for_page(agent, &turn_keys, &memory_unknown)?
        };
        for turn in turns {
            if unknown_turns.contains(&(turn.generation, turn.turn_id.clone())) {
                turn.state = TurnState::Unknown;
                turn.status = None;
            }
        }
        Ok(())
    }

    fn unknown_ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self
            .inner
            .unknown_commands
            .lock_recover()
            .iter()
            .cloned()
            .collect();
        ids.sort();
        ids
    }

    fn mode_name(&self) -> &'static str {
        match self.inner.mode.load(Ordering::SeqCst) {
            MODE_QUIESCE => "quiescing",
            MODE_RESTART => "restarting",
            MODE_DRAIN => "draining",
            MODE_FORCE => "forcing",
            _ => "open",
        }
    }
}

impl EventFilter {
    fn replay_floor(&self, store: &eliot_store::Store) -> Result<i64> {
        let agents: Vec<i64> = self
            .agents
            .iter()
            .filter_map(|agent| eliot_core::parse_agent_id(agent).ok())
            .collect();
        let kinds: Vec<&str> = self.kinds.iter().map(String::as_str).collect();
        let sources: Vec<&str> = self.sources.iter().map(String::as_str).collect();
        let var_scopes: Vec<&str> = self.var_scopes.iter().map(String::as_str).collect();
        store.event_replay_floor(
            (!self.agents.is_empty()).then_some(agents.as_slice()),
            &kinds,
            &sources,
            &var_scopes,
        )
    }

    fn require_replay_cursor(&self, store: &eliot_store::Store, after: i64) -> Result<()> {
        let floor = self.replay_floor(store)?;
        if after < floor {
            return Err(Error::new(
                ErrorCode::HistoryGap,
                format!(
                    "requested event history is no longer fully retained. Earliest resume cursor is {floor}."
                ),
            ));
        }
        Ok(())
    }

    fn matches(&self, event: &Event) -> bool {
        (self.agents.is_empty()
            || event
                .agent
                .as_ref()
                .is_some_and(|agent| self.agents.contains(agent))
            || (event.agent.is_none()
                && coordination::changed_var(event)
                    .is_some_and(|change| self.var_scopes.contains(&change.scope))))
            && (self.kinds.is_empty() || self.kinds.contains(&event.kind))
            && (self.sources.is_empty() || self.sources.contains(&event.source))
    }
}

fn normalize_attach(request: &SubmitCommand) -> Result<()> {
    if request.target.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "attach does not take an Agent target",
        ));
    }
    if request.request_id.is_some() || request.expected_turn_id.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "observe attach does not take a native request or turn binding",
        ));
    }
    reject_unknown_keys(
        &request.args,
        &[
            "mode",
            "profile",
            "harness",
            "native_scope",
            "native_ref",
            "project",
        ],
        "attach args",
    )?;
    if required_text(&request.args, "mode")? != "observe" {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "attach supports observe mode only",
        ));
    }
    for field in ["profile", "harness", "native_scope", "native_ref"] {
        let value = required_text(&request.args, field)?;
        if value.chars().any(char::is_control) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("attach {field} contains a control character"),
            ));
        }
    }
    let _ = optional_text(&request.args, "project")?;
    Ok(())
}

impl Router {
    fn resolve_profile_cached(&self, name: &str) -> Result<Value> {
        crate::config::resolve_profile_cached(
            &self.inner.profile_cache,
            &self.inner.data_root,
            name,
        )
    }
}

async fn freeze_attach_profile(
    cache: &Mutex<crate::config::ProfileCache>,
    data_root: &std::path::Path,
    stand_store_root: Option<&std::path::Path>,
    request: &mut SubmitCommand,
) -> Result<()> {
    let profile_name = required_text(&request.args, "profile")?;
    let harness = required_text(&request.args, "harness")?.to_owned();
    let mut snapshot = crate::config::resolve_profile_cached(cache, data_root, profile_name)?;
    if snapshot.get("harness").and_then(Value::as_str) != Some(harness.as_str()) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "attach harness does not match the selected profile",
        ));
    }
    let candidate = crate::adhoc::resolve_profile_command(
        profile_name,
        &harness,
        snapshot.get("cmd").and_then(Value::as_str),
    )
    .await?;
    crate::adhoc::write_profile_command_snapshot(&mut snapshot, candidate)?;
    crate::config::capture_observation_store_inputs(&mut snapshot, stand_store_root)?;
    install_frozen_profile(request, &harness, snapshot, true)
}

fn command_needs_worker(command: &Command) -> bool {
    command.verb != "inject"
        || eliot_core::decode_retained_inject_args(&command.args)
            .is_ok_and(|args| args.point == eliot_core::InjectPoint::ActiveTurn)
}

fn attention_inject_point(agent: &Agent) -> Option<eliot_core::InjectPoint> {
    let points = agent
        .effective
        .as_ref()?
        .get("context_points")?
        .as_array()?;
    [
        ("turn_safe_point", eliot_core::InjectPoint::TurnSafePoint),
        ("active_turn", eliot_core::InjectPoint::ActiveTurn),
    ]
    .into_iter()
    .find_map(|(name, point)| points.iter().any(|value| value == name).then_some(point))
}

fn rule_admission_dispatch_plan(
    admission: &eliot_store::Admission,
) -> Option<(String, Option<String>)> {
    let command = &admission.command;
    if matches!(command.state, CommandState::Accepted | CommandState::Queued) {
        let linked_id = admission
            .linked_command
            .as_ref()
            .filter(|linked| matches!(linked.state, CommandState::Accepted | CommandState::Queued))
            .map(|linked| linked.id.clone());
        return Some((command.id.clone(), linked_id));
    }
    if is_start_verb(command.verb.as_str())
        && command.state == CommandState::Applied
        && let Some(linked) = &admission.linked_command
        && matches!(linked.state, CommandState::Accepted | CommandState::Queued)
    {
        return Some((linked.id.clone(), None));
    }
    None
}

fn encoded_event_cost(event: &Event) -> Result<usize> {
    let encoded = serde_json::to_vec(event).map_err(|error| {
        Error::new(
            ErrorCode::Internal,
            format!("encode event page entry: {error}"),
        )
    })?;
    Ok(encoded.len().saturating_add(1))
}

/// Project-rule verbs that address a live Agent: authorization and
/// catch-up preparation both require their frozen target and generation.
/// Every other project verb (`run`, `launch`, `git.fetch`, `notify`,
/// `emit`, `mail.send`, `var.set`) is targetless on both paths. A newly
/// authorized Agent-bound verb must extend this one list, never a second
/// copy.
pub(crate) fn project_rule_action_binds_agent_target(verb: &str) -> bool {
    matches!(
        verb,
        "resume"
            | "stop"
            | "send"
            | "steer"
            | "inject"
            | "interrupt"
            | "approve"
            | "deny"
            | "answer"
    )
}

fn validate_rule_launch_action(
    request: &SubmitCommand,
    project: Option<&ProjectRegistrationView>,
) -> Result<()> {
    if request.verb != "launch" {
        return Ok(());
    }
    if !request.id.is_empty()
        || request.target.is_some()
        || request.expected_generation != Some(0)
        || request.expected_turn_id.is_some()
        || request.request_id.is_some()
        || request.probe
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "rule launch must be targetless, generation 0, and unbound",
        ));
    }
    let args = request
        .args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "rule launch args must be an object"))?;
    if args.keys().any(|key| {
        !matches!(
            key.as_str(),
            "profile" | "role" | "workspace" | "text" | "assignment" | "goal" | "no_policy"
        )
    }) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "rule launch accepts profile or role, workspace, text, assignment, goal and no_policy",
        ));
    }
    goals::launch::validate_launch_inputs(&request.args, project.is_none())?;
    let profile = args
        .get("profile")
        .map(|value| {
            value
                .as_str()
                .filter(|name| {
                    !name.trim().is_empty()
                        && name.trim() == *name
                        && !name.contains(concat!("$", "{"))
                })
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "rule launch profile must be a literal name",
                    )
                })
        })
        .transpose()?;
    if let Some(role) = args.get("role") {
        crate::config::validate_routing_role(role.as_str().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "rule launch role must be a literal name",
            )
        })?)?;
        if profile.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "rule launch uses profile or role",
            ));
        }
    }
    if args.contains_key("assignment") && project.is_some() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "folder assignment requires Owner automation",
        ));
    }
    let workspace = args
        .get("workspace")
        .and_then(Value::as_str)
        .filter(|workspace| {
            !workspace.trim().is_empty()
                && workspace.trim() == *workspace
                && !workspace.contains(concat!("$", "{"))
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "rule launch workspace must be a literal path",
            )
        })?;
    let text = match args.get("text") {
        None => None,
        Some(value) => Some(
            value
                .as_str()
                .filter(|text| !text.trim().is_empty())
                .ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "rule launch text must be nonempty")
                })?,
        ),
    };
    if let Some(registration) = project {
        registration.validate()?;
        if !registration.actions.iter().any(|action| action == "launch") {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project rule is not approved for launch",
            ));
        }
        if profile.is_some_and(|profile| {
            !registration
                .profiles
                .iter()
                .any(|approved| approved == profile)
        }) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project registration does not approve the launch profile",
            ));
        }
        // The project API displays Windows paths without the verbatim prefix.
        // Compare the same canonical checkout that Store will fence at admission.
        let canonical = crate::setup::canonical_directory(std::path::Path::new(workspace))
            .map_err(|_| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "project launch workspace is unavailable or unsafe",
                )
            })?;
        if canonical != std::path::Path::new(&registration.checkout) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project launch must use the registered checkout",
            ));
        }
        if text.is_some() && !registration.actions.iter().any(|action| action == "send") {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project launch text requires the send action grant",
            ));
        }
    }
    Ok(())
}

/// A prepared rule launch: the daemon may have frozen the standard managed
/// worktree of a worktree-mode project (an Owner rule cannot name one), and
/// Store prepares it exactly as for an interactive launch.
fn validate_rule_launch_preparation(prepared: &PreparedSubmission) -> Result<()> {
    if prepared.request.verb != "launch" {
        return Ok(());
    }
    validate_prepared_rule_launch_command(&prepared.request)
}

fn validate_prepared_rule_launch_command(request: &SubmitCommand) -> Result<()> {
    if request.verb != "launch" {
        return Ok(());
    }
    if !request.id.is_empty()
        || request.target.is_some()
        || request.expected_generation != Some(0)
        || request.expected_turn_id.is_some()
        || request.request_id.is_some()
        || request.probe
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "rule launch must be targetless, generation 0, and unbound",
        ));
    }
    let args = request.args.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "prepared rule launch args must be an object",
        )
    })?;
    if args.contains_key("worktree")
        || args.contains_key("base")
        || args
            .get("profile_snapshot")
            .and_then(|snapshot| snapshot.get("setup"))
            .and_then(Value::as_array)
            .is_some_and(|setup| !setup.is_empty())
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "rule launch cannot name a worktree or base or run profile setup",
        ));
    }
    let workspace = args
        .get("workspace")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "prepared rule launch has no workspace"))?;
    if args.get("project").and_then(Value::as_str) != Some(workspace) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "prepared rule launch project and workspace differ",
        ));
    }
    Ok(())
}

fn validate_project_rule_launch_command(
    registration: &ProjectRegistrationView,
    command: &Command,
) -> Result<()> {
    if command.verb != "launch" {
        return Ok(());
    }
    registration.validate()?;
    if !registration.actions.iter().any(|action| action == "launch") {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration no longer approves launch",
        ));
    }
    let profile = command
        .args
        .get("profile")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "project launch has no frozen profile",
            )
        })?;
    if !registration
        .profiles
        .iter()
        .any(|approved| approved == profile)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration no longer approves the launch profile",
        ));
    }
    let workspace = command
        .args
        .get("workspace")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "project launch has no workspace",
            )
        })?;
    if workspace != registration.checkout.as_str()
        || command.args.get("project").and_then(Value::as_str) != Some(workspace)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project launch workspace differs from the registered checkout",
        ));
    }
    if command.args.get("workspace_preparation").is_some()
        || command.args.get("worktree").is_some()
        || command.args.get("base").is_some()
        || command
            .args
            .get("profile_snapshot")
            .and_then(|snapshot| snapshot.get("setup"))
            .and_then(Value::as_array)
            .is_some_and(|setup| !setup.is_empty())
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "project rule launch cannot prepare a worktree or run profile setup",
        ));
    }
    if command.args.get("text").is_some()
        && !registration.actions.iter().any(|action| action == "send")
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project launch text requires the send action grant",
        ));
    }
    Ok(())
}

fn validate_rule_resume_action(
    request: &SubmitCommand,
    project: Option<&ProjectRegistrationView>,
) -> Result<()> {
    if request.verb != "resume" {
        return Ok(());
    }
    if !request.id.is_empty()
        || !request
            .target
            .as_deref()
            .is_some_and(|target| eliot_core::parse_agent_id(target).is_ok())
        || request
            .expected_generation
            .is_none_or(|generation| generation < 0)
        || request.expected_turn_id.is_some()
        || request.request_id.is_some()
        || request.probe
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "rule resume must bind the captured Agent and generation without turn or request fields",
        ));
    }
    let args = request
        .args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "rule resume args must be an object"))?;
    if args.keys().any(|key| key != "text") {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "rule resume accepts only optional new text; profile, subject and workspace are retained",
        ));
    }
    let text = match args.get("text") {
        None => None,
        Some(Value::String(text)) if !text.trim().is_empty() => Some(text),
        Some(_) => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "rule resume text must be a nonempty string when supplied",
            ));
        }
    };
    if text.is_some_and(|text| text.len() > MAX_EVENT_BYTES) {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "rule resume text exceeds the 64 KiB persisted-text limit",
        ));
    }
    if let Some(registration) = project {
        registration.validate()?;
        if !registration.actions.iter().any(|action| action == "resume") {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project rule is not approved for resume",
            ));
        }
        if text.is_some() && !registration.actions.iter().any(|action| action == "send") {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project resume text requires the send action grant",
            ));
        }
    }
    Ok(())
}

fn validate_rule_resume_preparation(
    prepared: &PreparedSubmission,
    project: Option<&ProjectRegistrationView>,
) -> Result<()> {
    if prepared.request.verb != "resume" {
        return Ok(());
    }
    validate_rule_resume_action(&prepared.request, project)?;
    if prepared.workspace.is_some() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "rule resume cannot create or prepare a workspace",
        ));
    }
    Ok(())
}

fn validate_retained_resume_agent(agent: &Agent, command: &Command) -> Result<i64> {
    if command.verb != "resume" {
        return Err(Error::new(ErrorCode::BadState, "command is not a resume"));
    }
    if !matches!(command.state, CommandState::Accepted | CommandState::Queued) {
        return Err(Error::new(
            ErrorCode::BadState,
            "resume source state must be captured before dispatch",
        ));
    }
    let target = command
        .target
        .as_deref()
        .filter(|target| eliot_core::parse_agent_id(target).is_ok())
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "resume target Agent is missing"))?;
    if target != agent.id {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume command target differs from its retained Agent",
        ));
    }
    if agent.observe_only || agent.state == eliot_core::AgentState::Unknown {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "observe-only or unknown Agents cannot resume",
        ));
    }
    let generation = command
        .expected_generation
        .or(command.generation)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::StaleGeneration,
                "resume did not capture its old generation",
            )
        })?;
    if agent.generation != generation || command.generation != Some(generation) {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "resume target no longer matches its retained generation",
        ));
    }
    if !matches!(
        agent.state,
        eliot_core::AgentState::Stopped
            | eliot_core::AgentState::Failed
            | eliot_core::AgentState::Lost
    ) || agent.active_turn.is_some()
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "resume requires a terminal Agent without an active turn",
        ));
    }
    validate_retained_resume_subject(agent)?;
    Ok(generation)
}

fn validate_retained_resume_subject(agent: &Agent) -> Result<()> {
    let native_scope = agent
        .native_scope
        .as_deref()
        .filter(|scope| !scope.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unsupported,
                "resume has no retained native scope",
            )
        })?;
    if agent
        .native_ref
        .as_deref()
        .is_none_or(|native_ref| native_ref.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "resume has no retained native subject",
        ));
    }
    let capabilities = HarnessCapabilities::for_harness(&agent.harness).ok_or_else(|| {
        Error::new(
            ErrorCode::Unsupported,
            format!("resume is not supported for the {} harness", agent.harness),
        )
    })?;
    if capabilities.frozen_store_environment.is_some() {
        let binding: NativeStoreBinding = agent
            .profile_snapshot
            .get("native_store_binding")
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unsupported,
                    "Codex resume requires a retained native store binding",
                )
            })
            .and_then(|value| {
                serde_json::from_value(value).map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "retained native store binding is malformed",
                    )
                })
            })?;
        if native_scope != binding.native_scope {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "resume native scope differs from its retained store binding",
            ));
        }
    } else if agent.profile_snapshot.get("native_store_binding").is_some() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "non-Codex resume cannot use a Codex native store binding",
        ));
    }
    Ok(())
}

fn validate_project_rule_resume_profile(
    registration: &ProjectRegistrationView,
    agent: &Agent,
) -> Result<()> {
    if !registration
        .profiles
        .iter()
        .any(|approved| approved == &agent.profile)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration does not approve the retained Agent profile",
        ));
    }
    Ok(())
}

fn validate_project_rule_resume_command(
    registration: &ProjectRegistrationView,
    command: &Command,
    linked_input_pending: bool,
) -> Result<()> {
    if command.verb != "resume" {
        return Ok(());
    }
    registration.validate()?;
    if !registration.actions.iter().any(|action| action == "resume") {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration no longer approves resume",
        ));
    }
    if linked_input_pending && !registration.actions.iter().any(|action| action == "send") {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration no longer approves the linked resume input",
        ));
    }
    if !command.args.as_object().is_some_and(|args| args.is_empty()) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "project resume command must retain its input in the linked send",
        ));
    }
    Ok(())
}

/// Whether a registration id was minted by project auto-discovery
/// (`project-<sha256>`): such ids are opaque and never name the standard
/// directory.
fn is_auto_project_id(id: &str) -> bool {
    id.len() == "project-".len() + 64
        && id.starts_with("project-")
        && id["project-".len()..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
}

/// The checkout folder name for a launch workspace path.
fn workspace_folder_name(workspace: &str) -> Option<String> {
    std::path::Path::new(workspace)
        .file_name()
        .and_then(|name| name.to_str())
        .map(str::to_owned)
}

fn fleet_observation<'a>(
    facts: &'a FleetObservationFacts,
    summary: &AgentSummary,
) -> Option<&'a Arc<ObservationFacts>> {
    facts
        .get(&summary.id)
        .filter(|facts| facts.generation == summary.generation)
}

/// Format display paths in an `agent.list` row. Project and scope are exact
/// filter keys, including when a legacy Agent uses a path as its project.
pub(crate) fn display_agent_summary(mut summary: AgentSummary) -> AgentSummary {
    if let Some(workspace) = summary.workspace.as_deref() {
        summary.workspace = Some(eliot_core::display_path(workspace));
    }
    if let Some(repo_common_dir) = summary.repo_common_dir.as_deref() {
        summary.repo_common_dir = Some(eliot_core::display_path(repo_common_dir));
    }
    summary
}

/// The joined Git observation names the workspace it read; it renders like
/// the Agent's own workspace.
fn display_observation(observation: &mut ObservationView) {
    if let ObservationView::Data(data) = observation
        && let GitView::Data(git) = &mut data.git
    {
        git.workspace = eliot_core::display_path(&git.workspace);
    }
}

/// Format display paths in an `agent.get` view using the same spelling as the
/// summary. Keep its project and scope usable as exact `agent.list` filters.
fn display_agent_get_response(response: &mut AgentGetResponse) {
    if let Some(workspace) = response.agent.workspace.as_deref() {
        response.agent.workspace = Some(eliot_core::display_path(workspace));
    }
    display_observation(&mut response.observation);
    if let Some(facts) = &mut response.instruction_delivery
        && let Some(workspace) = facts.source_workspace.as_deref()
    {
        facts.source_workspace = Some(eliot_core::display_path(workspace));
    }
}

/// Owner-facing spelling of one project registration view: `checkout`,
/// `repo_common_dir` and every live checkout path lose the verbatim prefix.
/// Stored registration values and Git identity comparisons stay untouched.
fn display_project_registration(registration: &mut ProjectRegistrationView) {
    registration.checkout = eliot_core::display_path(&registration.checkout);
    registration.repo_common_dir = eliot_core::display_path(&registration.repo_common_dir);
    for checkout in &mut registration.checkouts {
        checkout.path = eliot_core::display_path(&checkout.path);
    }
}

/// A path as the daemon's Git identity compares it: no verbatim prefix, one
/// separator, no trailing separator, case-insensitive on Windows. This is
/// the same spelling the desktop sidebar uses for `project:repo:*` keys.
fn display_path_key(path: &str) -> String {
    let path = if path.starts_with(r"\\?\UNC\") {
        path.to_owned()
    } else {
        path.strip_prefix(r"\\?\").unwrap_or(path).to_owned()
    };
    let unified = path.replace('\\', "/");
    let trimmed = unified.trim_end_matches('/');
    if cfg!(windows) {
        trimmed.to_lowercase()
    } else {
        trimmed.to_owned()
    }
}

/// The repository folder implied by a Git common directory:
/// `<folder>/.git` is checked out at `folder`; any other common directory
/// names itself without a trailing `.git`. Mirrors the desktop sidebar.
fn repository_folder(common_dir: &str) -> Option<String> {
    let shown = if common_dir.starts_with(r"\\?\UNC\") {
        common_dir.to_owned()
    } else {
        common_dir
            .strip_prefix(r"\\?\")
            .unwrap_or(common_dir)
            .to_owned()
    };
    let shown = shown.trim_end_matches(['\\', '/']);
    let mut parts = shown.rsplitn(2, ['\\', '/']);
    let last = parts.next().unwrap_or(shown);
    if last.eq_ignore_ascii_case(".git")
        && let Some(main) = parts.next().filter(|main| !main.is_empty())
    {
        return workspace_folder_name(main);
    }
    let name = last
        .strip_suffix(".git")
        .filter(|name| !name.is_empty())
        .unwrap_or(last);
    (!name.is_empty()).then(|| name.to_owned())
}

/// The project's logical name for a standard worktree directory
/// (docs/spec/configuration.md): the owner's `[desktop] display_names`
/// entry first, else the `origin` repository name read live from Git without
/// credentials, else the main checkout's folder. A registration ID names
/// nothing a person reads and is never used.
async fn project_logical_name(
    data_root: &std::path::Path,
    registration_id: Option<&str>,
    workspace: &str,
) -> Result<String> {
    let git = crate::workspace_git::WorkspaceGit::new().ok();
    let mut common_dir: Option<String> = None;
    if let Some(git) = git.as_ref()
        && let Ok((_, common)) = git.repository_identity(workspace).await
    {
        common_dir = Some(common);
    }
    // The owner's display name wins when one names this project.
    {
        let mut keys = Vec::new();
        if let Some(common) = common_dir.as_deref() {
            keys.push(format!("project:repo:{}", display_path_key(common)));
        }
        if let Some(id) = registration_id.filter(|id| !id.trim().is_empty()) {
            keys.push(format!("project:{id}"));
        }
        keys.push(format!("project:folder:{}", display_path_key(workspace)));
        if let Some(name) = crate::config::load_project_display_name(data_root, &keys)
            && !name.trim().is_empty()
        {
            return Ok(name);
        }
    }
    // Else the repository name of the `origin` remote.
    if let (Some(git), Some(common)) = (git.as_ref(), common_dir.as_deref()) {
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(30);
        if let Some(origin) = git.origin_name(common, deadline).await
            && !origin.trim().is_empty()
        {
            return Ok(origin);
        }
    }
    // Else the main checkout's folder: registration IDs (including
    // configured ones) never name the directory.
    if let Some(common) = common_dir.as_deref()
        && let Some(folder) = repository_folder(common)
        && !folder.trim().is_empty()
    {
        return Ok(folder);
    }
    workspace_folder_name(workspace)
        .filter(|folder| !folder.trim().is_empty())
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch workspace has no project name"))
}

/// Naming parts for a standard worktree directory: the project's logical
/// name (display name, else origin, else main checkout folder) and the
/// prompt text the Store slugs into the worktree path leaf
/// `<agent>-<task-slug>`.
/// A daemon-set `auto_worktree` hint (manager launches) wins when present.
async fn generated_naming(
    data_root: &std::path::Path,
    request: &SubmitCommand,
) -> Result<(String, String)> {
    if let Some(hint) = request.args.get("auto_worktree") {
        let project = hint
            .get("project")
            .and_then(Value::as_str)
            .filter(|project| !project.trim().is_empty())
            .ok_or_else(|| Error::new(ErrorCode::Internal, "auto worktree hint has no project"))?;
        let task = hint
            .get("task")
            .and_then(Value::as_str)
            .unwrap_or("manager");
        // A hint already carries the resolved logical name (manager
        // launches resolve it before hinting). An opaque auto-discovered id
        // that reaches here anyway falls back to the checkout folder.
        if is_auto_project_id(project)
            && let Some(folder) = request
                .args
                .get("workspace")
                .and_then(Value::as_str)
                .and_then(workspace_folder_name)
        {
            return Ok((folder, task.to_owned()));
        }
        return Ok((project.to_owned(), task.to_owned()));
    }
    let workspace = request
        .args
        .get("workspace")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let registered = request
        .args
        .get("registered_project")
        .and_then(Value::as_str);
    let project = project_logical_name(data_root, registered, workspace).await?;
    let task = request
        .args
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Ok((project, task))
}

fn normalize_launch(request: &mut SubmitCommand, principal: &Principal) -> Result<()> {
    if request.verb != "launch" {
        return Ok(());
    }
    reject_launch_derived_keys(&request.args)?;
    goals::launch::validate_launch_inputs(&request.args, matches!(principal, Principal::Owner))?;
    let launch = LaunchCommandArgs::read(&request.args)?;
    check_named_launch_selectors(&request.args, &launch, principal)?;
    if request.args.get("role").is_some() {
        let role = launch
            .role
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch role must be a name"))?;
        crate::config::validate_routing_role(role)?;
        if request.args.get("profile").is_some() || request.args.get("harness").is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch role requires an omitted profile and harness",
            ));
        }
    }
    if request.args.get("worktree").is_some() {
        let Some(branch) = launch.worktree.as_deref() else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "worktree must name a new branch",
            ));
        };
        // A bare `--worktree` carries an empty value and means "generate the
        // standard branch". Any other blank value is rejected.
        if !branch.is_empty() && branch.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "worktree must name a new branch",
            ));
        }
    } else if request.args.get("base").is_some() {
        return Err(Error::new(ErrorCode::Invalid, "base requires worktree"));
    }
    if request.args.get("base").is_some()
        && launch
            .base
            .as_deref()
            .is_none_or(|base| base.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "base must be a nonempty local ref",
        ));
    }
    let workspace = launch
        .workspace
        .as_deref()
        .filter(|workspace| !workspace.trim().is_empty())
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch requires a workspace path"))?;
    let workspace = std::fs::canonicalize(workspace).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "launch workspace must be an existing directory",
        )
    })?;
    if !workspace.is_dir() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "launch workspace must be a directory",
        ));
    }
    let workspace = workspace
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "workspace path is not valid UTF-8"))?
        .to_owned();
    let args = request
        .args
        .as_object_mut()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
    // Owner launches without a harness may omit the profile; the freeze step
    // resolves their single configured routing.default candidate. Agent
    // children may also omit it to inherit the parent's frozen profile.
    // Ad-hoc Owner launch names a harness instead of a profile.
    if args.contains_key("harness") {
        let Some(name) = launch
            .harness
            .as_deref()
            .filter(|name| !name.trim().is_empty())
        else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch harness must be a non-empty string",
            ));
        };
        crate::adhoc::validate_adhoc_harness(name)?;
        if args.get("profile").is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch profile and harness are mutually exclusive",
            ));
        }
        if args.get("parent").is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "ad-hoc launch cannot have a parent",
            ));
        }
        for (field, value) in [
            ("model", launch.model.as_deref()),
            ("effort", launch.effort.as_deref()),
            ("auth", launch.auth.as_deref()),
            ("access", launch.access.as_deref()),
        ] {
            if args.contains_key(field) && value.is_none_or(|text| text.trim().is_empty()) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("launch {field} must be a non-empty string"),
                ));
            }
        }
        if let Some(access) = launch.access.as_deref() {
            eliot_core::api::harness::AdhocAccess::parse(access)?;
        }
    } else {
        for field in ["auth", "access"] {
            if args.get(field).is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("launch {field} requires a harness for ad-hoc launch"),
                ));
            }
        }
        if !args.contains_key("profile")
            && let Some(field) = eliot_core::PROVIDER_LAUNCH_OVERRIDE_FIELDS
                .iter()
                .find(|field| args.contains_key(**field))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("launch {field} requires an ad-hoc harness or saved role profile"),
            ));
        }
        if args.contains_key("profile")
            && launch
                .profile
                .as_deref()
                .is_none_or(|name| name.trim().is_empty())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch profile must be a non-empty string",
            ));
        }
    }
    args.insert("workspace".to_owned(), Value::String(workspace.clone()));
    args.insert(
        "project".to_owned(),
        Value::String(if launch.chat == Some(true) {
            String::new()
        } else {
            workspace
        }),
    );
    Ok(())
}

fn check_named_launch_selectors(
    args: &Value,
    launch: &LaunchCommandArgs,
    principal: &Principal,
) -> Result<()> {
    if args.get("harness").is_some() && args.get("profile_model").is_none() {
        return Ok(());
    }
    if ["model", "profile_model", "effort"]
        .into_iter()
        .all(|field| args.get(field).is_none())
    {
        return Ok(());
    }
    if !(matches!(principal, Principal::Agent { .. })
        || matches!(principal, Principal::Owner) && args.get("parent").is_none())
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "model and effort selection requires a parentless Owner or an authorized Agent",
        ));
    }
    if args.get("harness").is_some()
        || args.get("role").is_some()
        || launch
            .profile
            .as_deref()
            .is_none_or(|profile| profile.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "named launch model and effort selection requires an explicit profile",
        ));
    }
    if args.get("model").is_some() && launch.profile_model.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "model and profile_model are mutually exclusive",
        ));
    }
    for (field, model) in [
        ("model", launch.model.as_deref()),
        ("profile_model", launch.profile_model.as_deref()),
    ] {
        if args.get(field).is_some() && !model.is_some_and(crate::config::valid_model_selector) {
            return Err(Error::invalid_field(
                format!("args.{field}"),
                "an exact model ID",
            ));
        }
    }
    if args.get("effort").is_some()
        && !launch.effort.as_deref().is_some_and(|effort| {
            !effort.is_empty() && effort == effort.trim() && !effort.chars().any(char::is_control)
        })
    {
        return Err(Error::invalid_field(
            "args.effort",
            "an exact reasoning effort",
        ));
    }
    if let Some(field) = eliot_core::PROVIDER_LAUNCH_OVERRIDE_FIELDS
        .iter()
        .copied()
        .filter(|field| !matches!(*field, "model" | "effort"))
        .chain(["local_provider"])
        .find(|field| args.get(*field).is_some())
    {
        return Err(Error::invalid_field(
            format!("args.{field}"),
            "omit route and native overrides on a saved profile model selection",
        ));
    }
    Ok(())
}

fn normalize_resume(request: &mut SubmitCommand) -> Result<()> {
    let args = request
        .args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "resume args must be an object"))?;
    for reserved in [
        "profile",
        "harness",
        "profile_snapshot",
        "workspace",
        "project",
        "source_plan",
        "target_environment",
        "resume_from",
        "native_scope",
        "native_ref",
        "prompt",
        "worktree",
        "base",
        "workspace_preparation",
        "repo_common_dir",
        "base_oid",
        "worktree_path",
        "frozen_setup",
        "setup",
        "target_generation",
    ] {
        if args.contains_key(reserved) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("resume field {reserved} is retained by the Agent or Store"),
            ));
        }
    }
    Ok(())
}

fn validate_plugin_command_args(request: &SubmitCommand) -> Result<()> {
    let args = request
        .args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "command args must be an object"))?;
    for reserved in ["expected_turn_id", "turn_id", "request_id", "context_items"] {
        if args.contains_key(reserved) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("command field {reserved} is captured by the daemon or Store"),
            ));
        }
    }
    Ok(())
}

/// Bounded mismatch text for the doctor: the payload's message when present,
/// else the compact payload truncated to one short line. Shapes belong to
/// k68; the doctor never assumes them.
fn doctor_mismatch_text(data: &Value) -> Option<String> {
    if let Some(message) = data
        .get("message")
        .and_then(Value::as_str)
        .filter(|message| !message.trim().is_empty())
    {
        return Some(message.chars().take(256).collect());
    }
    let compact = serde_json::to_string(data).ok()?;
    if compact.is_empty() {
        return None;
    }
    Some(compact.chars().take(256).collect())
}

fn validate_answer_request(store: &eliot_store::Store, request: &SubmitCommand) -> Result<()> {
    if store.get_command(&request.id)?.is_some() {
        // Store enforces the retained principal/payload binding on this retry.
        return Ok(());
    }
    let Some(target) = request.target.as_deref() else {
        return Ok(());
    };
    let agent = match store.get_agent(target) {
        Ok(Some(agent)) => agent,
        Ok(None) => return Ok(()),
        Err(error) if matches!(error.code.as_str(), "invalid" | "not_found") => return Ok(()),
        Err(_) => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "pending request details are unavailable before answer admission",
            ));
        }
    };
    if request
        .expected_generation
        .is_some_and(|expected| expected != agent.generation)
    {
        return Ok(());
    }
    let pending = match request.request_id.as_deref() {
        Some(request_id) => agent
            .pending
            .iter()
            .find(|pending| pending.id == request_id)
            .cloned(),
        None if agent.pending.len() == 1 => agent.pending.first().cloned(),
        None => None,
    };
    let Some(pending) = pending else {
        return Ok(());
    };
    if request
        .expected_turn_id
        .as_deref()
        .is_some_and(|turn_id| turn_id != pending.turn_id)
    {
        return Ok(());
    }
    if contains_secret_question(&pending.details) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "secret native request answers are not supported",
        ));
    }
    Ok(())
}

struct RetainedLaunchProfile {
    harness: String,
    snapshot: Value,
    command_has_harness: bool,
    command_has_snapshot: bool,
    profile: String,
    profile_choice: Option<Value>,
    workspace: Option<Value>,
    project: Option<Value>,
    registered_project: Option<Value>,
    preparation: Option<Value>,
    agent_child: bool,
}

fn install_retained_attach_profile(
    store: &eliot_store::Store,
    request: &mut SubmitCommand,
) -> Result<bool> {
    let Some(command) = store.get_command(&request.id)? else {
        return Ok(false);
    };
    if command.verb != "attach" {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "mutation id is already bound to another command",
        ));
    }
    let snapshot = command
        .args
        .get("profile_snapshot")
        .filter(|snapshot| snapshot.is_object())
        .cloned();
    let snapshot = match snapshot {
        Some(snapshot) => snapshot,
        None => command
            .target
            .as_deref()
            .map(|target| store.get_agent(target))
            .transpose()?
            .flatten()
            .map(|agent| agent.profile_snapshot)
            .filter(Value::is_object)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::BadState,
                    "retained observe attach has no frozen profile",
                )
            })?,
    };
    request
        .args
        .as_object_mut()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "attach args must be an object"))?
        .insert("profile_snapshot".to_owned(), snapshot);
    Ok(true)
}

fn retained_launch_profile(
    store: &eliot_store::Store,
    request: &SubmitCommand,
) -> Result<Option<RetainedLaunchProfile>> {
    let Some(command) = store.get_command(&request.id)? else {
        return Ok(None);
    };
    if command.verb != "launch" {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "mutation id is bound to another command",
        ));
    }

    let command_has_harness = command.args.get("harness").is_some();
    let command_has_snapshot = command.args.get("profile_snapshot").is_some();
    let stored_profile = command
        .args
        .get("profile")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let profile_choice = command
        .args
        .get("profile_choice")
        .filter(|choice| choice.is_object())
        .cloned();
    let workspace = command.args.get("workspace").cloned();
    let project = command.args.get("project").cloned();
    let registered_project = command.args.get("registered_project").cloned();
    let preparation = command.args.get("workspace_preparation").cloned();
    let agent_child =
        command.principal.starts_with("agent:") && command.args.get("parent").is_some();
    let stored_snapshot = command
        .args
        .get("profile_snapshot")
        .filter(|snapshot| snapshot.is_object())
        .cloned();
    let stored_harness = command
        .args
        .get("harness")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    if let (Some(harness), Some(snapshot)) = (stored_harness, stored_snapshot) {
        // Profile was required on every admitted launch, so a missing or
        // non-string field on a retained command is malformed, never a
        // legacy shape to repair from the Agent row.
        let profile = stored_profile.ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "retained launch profile field is missing or malformed",
            )
        })?;
        return Ok(Some(RetainedLaunchProfile {
            harness,
            snapshot,
            command_has_harness,
            command_has_snapshot,
            profile,
            profile_choice,
            workspace,
            project,
            registered_project,
            preparation,
            agent_child,
        }));
    }

    // Older L1 admissions did not keep the resolved route in command.args. Their
    // Agent row is already the retained source of truth, so reuse it without a
    // config read and preserve the original command payload for Store id binding.
    if let Some(target) = command.target.as_deref()
        && let Some(agent) = store.get_agent(target)?
    {
        let profile = stored_profile.ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "retained launch profile field is missing or malformed",
            )
        })?;
        return Ok(Some(RetainedLaunchProfile {
            harness: agent.harness,
            snapshot: agent.profile_snapshot,
            command_has_harness,
            command_has_snapshot,
            profile,
            profile_choice,
            workspace,
            project,
            registered_project,
            preparation,
            agent_child,
        }));
    }

    Err(Error::new(
        ErrorCode::BadState,
        "retained launch has no frozen profile on its Agent row",
    ))
}

fn install_frozen_profile(
    request: &mut SubmitCommand,
    harness: &str,
    snapshot: Value,
    require_snapshot_harness: bool,
) -> Result<()> {
    if !is_supported_harness(harness) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            format!("unsupported launch harness {harness}"),
        ));
    }
    let Some(snapshot_object) = snapshot.as_object() else {
        return Err(Error::new(
            ErrorCode::Invalid,
            "resolved profile snapshot must be a JSON object",
        ));
    };
    match snapshot_object.get("harness").and_then(Value::as_str) {
        Some(snapshot_harness) if snapshot_harness != harness => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "resolved profile harness does not match its snapshot",
            ));
        }
        None if require_snapshot_harness => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "resolved profile snapshot must include its harness",
            ));
        }
        _ => {}
    }
    validate_pass_env_references(snapshot_object, require_snapshot_harness)?;
    let args = request
        .args
        .as_object_mut()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
    args.insert("harness".to_owned(), Value::String(harness.to_owned()));
    args.insert("profile_snapshot".to_owned(), snapshot);
    Ok(())
}

fn install_retained_profile(
    request: &mut SubmitCommand,
    retained: RetainedLaunchProfile,
) -> Result<()> {
    let RetainedLaunchProfile {
        harness,
        snapshot,
        command_has_harness,
        command_has_snapshot,
        profile,
        profile_choice,
        workspace,
        project,
        registered_project,
        preparation,
        agent_child,
    } = retained;
    let same_workspace = match (
        request.args.get("workspace").and_then(Value::as_str),
        workspace.as_ref().and_then(Value::as_str),
    ) {
        (Some(requested), Some(stored)) => same_retained_workspace(requested, stored),
        (None, Some(_))
            if agent_child && matches!(request.args.get("workspace"), None | Some(Value::Null)) =>
        {
            true
        }
        _ => false,
    };
    // Match the exact payload shape that Store admitted. This keeps retries of
    // pre-snapshot L1 commands bound to their original caller arguments.
    let args = request
        .args
        .as_object_mut()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
    if command_has_harness {
        args.insert("harness".to_owned(), Value::String(harness));
    } else {
        args.remove("harness");
    }
    if command_has_snapshot {
        args.insert("profile_snapshot".to_owned(), snapshot);
    } else {
        args.remove("profile_snapshot");
    }
    // Restore the admitted profile only when the retry omits it, so a
    // no-profile retry hashes to the persisted digest and an explicitly
    // changed profile stays untouched for the canonical id_conflict check.
    if !args.contains_key("profile") {
        args.insert("profile".to_owned(), Value::String(profile));
        if let Some(choice) = profile_choice {
            args.insert("profile_choice".to_owned(), choice);
        }
    }
    if let Some(preparation) = preparation {
        args.insert("workspace_preparation".to_owned(), preparation);
    } else {
        args.remove("workspace_preparation");
    }
    // An Agent child's omitted workspace inherits the retained workspace,
    // without consulting a changed parent or the filesystem on exact replay.
    // Normalize only the same caller workspace without touching the filesystem.
    // A changed path/branch/base/text stays in the payload for Store's id_conflict.
    if same_workspace {
        if let Some(workspace) = workspace {
            args.insert("workspace".to_owned(), workspace);
        }
        if let Some(project) = project {
            args.insert("project".to_owned(), project);
        }
        if let Some(project) = registered_project {
            args.insert("registered_project".to_owned(), project);
        } else {
            args.remove("registered_project");
        }
    }
    Ok(())
}

fn retained_preparation(args: &Value) -> Result<Option<WorkspacePreparationInput>> {
    args.get("workspace_preparation")
        .map(|input| {
            serde_json::from_value(input.clone())
                .map_err(|_| Error::new(ErrorCode::Internal, "retained workspace input is invalid"))
        })
        .transpose()
}

fn same_retained_workspace(requested: &str, stored: &str) -> bool {
    if requested.trim().is_empty() || stored.is_empty() {
        return false;
    }
    let (Ok(requested), Ok(stored)) = (std::path::absolute(requested), std::path::absolute(stored))
    else {
        return false;
    };
    #[cfg(windows)]
    {
        let normalized = |path: &std::path::Path| {
            let path = path.to_string_lossy().replace('\\', "/");
            match path.strip_prefix("//?/UNC/") {
                Some(rest) => format!("//{rest}"),
                None => path.strip_prefix("//?/").unwrap_or(&path).to_owned(),
            }
            .trim_end_matches('/')
            .to_owned()
        };
        normalized(&requested).eq_ignore_ascii_case(&normalized(&stored))
    }
    #[cfg(not(windows))]
    {
        requested == stored
    }
}

// Retained-ID hydration precedes normalize_launch. Resolve only mismatched
// spellings of an existing workspace; the lexical fast path still works when
// a previously admitted workspace has since been removed.
fn align_retained_workspace_alias(request: &mut SubmitCommand, stored: Option<&Value>) {
    let Some(stored) = stored.and_then(Value::as_str).map(str::to_owned) else {
        return;
    };
    let Some(requested) = request
        .args
        .get("workspace")
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        return;
    };
    if same_retained_workspace(&requested, &stored) {
        return;
    }

    let (Ok(requested_path), Ok(stored_path)) = (
        std::fs::canonicalize(&requested),
        std::fs::canonicalize(&stored),
    ) else {
        return;
    };
    let (Some(requested_path), Some(stored_path)) = (requested_path.to_str(), stored_path.to_str())
    else {
        return;
    };
    if !same_retained_workspace(requested_path, stored_path) {
        return;
    }

    // normalize_launch stores the canonical path. Align an existing alias to
    // that retained spelling so Store sees the original same-ID payload.
    if let Some(args) = request.args.as_object_mut() {
        args.insert("workspace".to_owned(), Value::String(stored));
    }
}

fn reject_launch_derived_keys(args: &Value) -> Result<()> {
    let args = args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
    if args.contains_key("profile_snapshot") {
        return Err(Error::new(
            ErrorCode::Invalid,
            "omit profile_snapshot for launch; the daemon freezes it from the named profile (Agent children reuse the parent snapshot or name a child_profiles entry)",
        ));
    }
    for reserved in [
        "registered_project",
        RULE_WORKTREE_GUARD_ARG,
        eliot_core::PROJECT_CHECK_GOAL_ARG,
        eliot_core::PROJECT_POLICY_APPLIED_ARG,
        "admission_mode",
        "auto_worktree",
        "project_assignment_launch",
        "project_transfer_launch",
        "profile_choice",
        "goal_audit_source",
        "instruction_sources",
        sources::RETAINED_SOURCE_SNAPSHOT,
        sources::LAUNCH_OWNER_RULES,
        "source_plan",
        "target_environment",
        "workspace_preparation",
        "repo_common_dir",
        "base_oid",
        "worktree_path",
        "frozen_setup",
        "setup",
        "target_generation",
        // Switch-only markers the worker sets after preparation; a launch
        // caller can never carry a verified target revision or a retained
        // blank scope past admission.
        SWITCH_PROJECT_REVISION_ARG,
        SWITCH_BLANK_SCOPE_ARG,
    ] {
        if args.contains_key(reserved) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("launch field {reserved} is resolved by the daemon"),
            ));
        }
    }
    Ok(())
}

fn validate_pass_env_references(
    snapshot: &serde_json::Map<String, Value>,
    required: bool,
) -> Result<()> {
    let Some(value) = snapshot.get("pass_env") else {
        if required {
            return Err(Error::new(
                ErrorCode::Invalid,
                "resolved profile must store pass_env references",
            ));
        }
        return Ok(());
    };
    let names = value.as_array().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "profile pass_env must be an array of names",
        )
    })?;
    for name in names {
        let name = name
            .as_str()
            .filter(|name| valid_environment_name(name))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "profile pass_env entries must be environment variable names",
                )
            })?;
        if crate::config::reserved_eliot_environment_name(name) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "profile pass_env cannot include reserved ELIOT_* names",
            ));
        }
    }
    Ok(())
}

fn is_native_control_verb(verb: &str) -> bool {
    matches!(
        verb,
        "send"
            | "steer"
            | "inject"
            | "interrupt"
            | "abort"
            | "approve"
            | "deny"
            | "answer"
            | "stop"
            | "resume"
            | "configure"
            | "compact"
            | "fork"
            | "background"
    )
}

fn require_owner(principal: &Principal) -> Result<()> {
    if matches!(principal, Principal::Owner) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::NotAllowed,
            "method requires the owner principal",
        ))
    }
}

fn diagnostic_principal(principal: &Principal) -> String {
    match principal {
        Principal::Owner => "owner".to_owned(),
        Principal::RemoteManager(grant) => format!("remote:{}:{}", grant.instance, grant.revision),
        Principal::Swarm(name) => (*name).to_owned(),
        Principal::MemoryInference { client_id, .. } => format!("memory_inference:{client_id}"),
        Principal::Agent { id, generation } => format!("{id}#{generation}"),
        Principal::Attempt(scope, _) => format!("attempt:{}:{}", scope.attempt_id, scope.rev),
        Principal::ProjectRule { registration } => format!("project:{}", registration.id),
        Principal::Run { run_command_id } => format!("run:{run_command_id}"),
    }
}
fn principal_name(principal: &Principal) -> String {
    match principal {
        Principal::Owner => "owner".to_owned(),
        Principal::RemoteManager(grant) => format!("remote:{}:{}", grant.instance, grant.revision),
        Principal::Swarm(name) => (*name).to_owned(),
        Principal::MemoryInference { client_id, .. } => format!("memory_inference:{client_id}"),
        Principal::Agent { id, generation } => format!("agent:{id}:{generation}"),
        Principal::Attempt(scope, _) => format!("attempt:{}:{}", scope.attempt_id, scope.rev),
        Principal::ProjectRule { registration } => format!("project:{}", registration.id),
        Principal::Run { run_command_id, .. } => format!("run:{run_command_id}"),
    }
}

fn rule_principal(project: Option<&str>) -> String {
    project.map_or_else(
        || "owner".to_owned(),
        |project| format!("project:{project}"),
    )
}

fn task_launch_submit_result(receipt: eliot_core::api::TaskMutationResponse) -> Value {
    json!(CommandSubmitResponse {
        command_id: receipt.id.clone(),
        agent: None,
        generation: None,
        state: CommandState::Applied,
        outcome: Some(json!({ "task": receipt })),
        linked_command: None,
    })
}

fn submit_result(command: &Command, linked: Option<&Command>) -> CommandSubmitResponse {
    CommandSubmitResponse {
        command_id: command.id.clone(),
        agent: command.target.clone(),
        generation: command.generation,
        state: command.state,
        outcome: command.outcome.clone(),
        linked_command: linked.map(|command| command.id.clone()),
    }
}

fn authorize_event_filter(raw: EventsFilter, principal: &Principal) -> Result<EventFilter> {
    raw.validate()?;
    let mut filter = EventFilter {
        agents: raw.agents.into_iter().collect(),
        kinds: raw.kinds.into_iter().collect(),
        sources: raw.sources.into_iter().collect(),
        var_scopes: HashSet::new(),
    };
    if let Principal::Agent { id, .. } = principal
        && !filter.agents.is_empty()
        && !filter.agents.contains(id)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "event filter is outside the caller's scope",
        ));
    }
    if let Principal::Agent { id, .. } = principal {
        filter.agents.clear();
        filter.agents.insert(id.clone());
    }
    Ok(filter)
}

fn contains_secret_question(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(contains_secret_question),
        Value::Object(object) => {
            object.get("is_secret").and_then(Value::as_bool) == Some(true)
                || object.get("isSecret").and_then(Value::as_bool) == Some(true)
                || object.values().any(contains_secret_question)
        }
        _ => false,
    }
}

fn contains_known_secret(value: &Value, secrets: &SecretSet) -> bool {
    let secrets = secrets.lock_recover();
    contains_secret_value(value, &secrets)
}

fn contains_known_secret_including_keys(value: &Value, secrets: &SecretSet) -> bool {
    let secrets = secrets.lock_recover();
    SecretPolicy::new(secrets.iter()).contains_value(value)
}

fn contains_secret_value(value: &Value, secrets: &HashSet<String>) -> bool {
    match value {
        Value::String(text) => secrets
            .iter()
            .any(|secret| !secret.is_empty() && text.contains(secret)),
        Value::Array(items) => items
            .iter()
            .any(|item| contains_secret_value(item, secrets)),
        Value::Object(object) => object
            .values()
            .any(|item| contains_secret_value(item, secrets)),
        _ => false,
    }
}

fn required_text<'a>(params: &'a Value, field: &str) -> Result<&'a str> {
    params
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{field} must be a non-empty string"),
            )
        })
}

fn optional_text<'a>(params: &'a Value, field: &str) -> Result<Option<&'a str>> {
    match params.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if !text.trim().is_empty() => Ok(Some(text)),
        _ => Err(Error::new(
            ErrorCode::Invalid,
            format!("{field} must be a non-empty string"),
        )),
    }
}

fn reject_unknown_keys(params: &Value, allowed: &[&str], method: &str) -> Result<()> {
    let object = params.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            format!("{method} params must be an object"),
        )
    })?;
    reject_unknown_map_keys(object, allowed, method)
}

fn reject_unknown_map_keys(
    object: &serde_json::Map<String, Value>,
    allowed: &[&str],
    method: &str,
) -> Result<()> {
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        Err(Error::new(
            ErrorCode::Unsupported,
            format!("{method} field {key} is unsupported"),
        ))
    } else {
        Ok(())
    }
}

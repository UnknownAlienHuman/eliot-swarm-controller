//! OS facts and ephemeral counters, independent of the native lifecycle source.
#[cfg(target_os = "linux")]
use crate::platform::unix::{LinuxProcessSweep, enumerate_process_sweep};
use crate::{
    bus::Bus,
    common::now_ms,
    config::GitBaseNoticeConfig,
    fs_invalidation::WorkspaceInvalidation,
    git_monitor::{GitHistoryCursor, GitProbe, normalize_hint},
    platform::CustodyObserver,
    router::SecretSet,
    workspace_git::{DiffCheckout, ProjectReadbackEvent, watch_checkout},
};
use eliot_core::ErrorCode;
use eliot_core::{
    Agent, AgentEdit, AgentState, CommandScope, Error, FileChangeHint, GitBaseline, GitHintPage,
    GitSnapshot, ProcessIdentity, ProcessRecord, ProcessSample, ProcessSnapshot, ProcessState,
    Result, SessionUsage, SourceGap, WorkspacePhase, WorkspacePreparation,
    api::{
        ChildRunLineCounts, FilesystemInvalidationState, FilesystemInvalidationView,
        GitObservation, GitView, LivenessBasis, LivenessView, MonitoringSourceState,
        ObservationData, ObservationView, ProcessStatsView, SourceState, StatsCoverage,
        WorkspaceObservation, WorkspaceView,
    },
};
use eliot_plugin::{
    process_activity::{StallDetector, StallObservation},
    sync::LockExt,
};
use eliot_store::{Store, TurnStallEvidence};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, watch},
    time::{Instant, MissedTickBehavior, interval, sleep_until, timeout_at},
};

const SAMPLE_INTERVAL: Duration = Duration::from_secs(2);
const SAMPLE_TTL_MS: i64 = 4_000;
const QUIET_GIT_RECONCILE: Duration = Duration::from_secs(300);
const QUIET_GIT_TTL_MS: i64 = 306_000;
const PAGE_LIMIT: usize = 1_000;
/// Maximum Git bindings snapshotted under one Store mutex acquisition.
/// Each binding costs a handful of small reads plus one bounded hint page
/// (at most `PAGE_LIMIT` entries); chunking keeps that work bounded while
/// filesystem and native probe work stays outside the lock.
const GIT_INPUTS_PER_SNAPSHOT: usize = 32;
const GIT_MAX_BACKOFF: Duration = Duration::from_secs(30);
const WATCH_RETRY: Duration = Duration::from_secs(30);

type Key = (String, i64);

pub(crate) struct ObservationFacts {
    pub(crate) id: String,
    pub(crate) generation: i64,
    state: AgentState,
    processes: Vec<ProcessRecord>,
    last_model_progress: Option<i64>,
    source_healthy: Option<bool>,
    workspace: Result<Option<WorkspaceFacts>>,
    git: Result<GitFacts>,
    cacheable: bool,
}

impl ObservationFacts {
    pub(crate) fn cacheable(&self, view: &ObservationView) -> bool {
        self.cacheable
            && !matches!(
                view,
                ObservationView::Data(data)
                    if self.git.is_ok() && !matches!(data.git, GitView::Data(_))
            )
    }
}

struct WorkspaceFacts {
    generation: i64,
    phase: WorkspacePhase,
    setup_index: usize,
    processes: Vec<ProcessRecord>,
    source: Option<SourceState>,
}

struct GitFacts {
    workspace: String,
    baseline: Option<GitBaseline>,
    edits: Vec<AgentEdit>,
    source: Option<MonitoringSourceState>,
    source_checked: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct WorkspaceProcessContext {
    pub agent: String,
    pub target_generation: i64,
    pub command_id: String,
    pub role: &'static str,
    pub setup_index: Option<usize>,
}

impl WorkspaceProcessContext {
    pub(crate) fn new(
        preparation: &WorkspacePreparation,
        command_id: &str,
        role: &'static str,
        setup_index: Option<usize>,
    ) -> Self {
        Self {
            agent: preparation.agent.clone(),
            target_generation: preparation.target_generation,
            command_id: command_id.to_owned(),
            role,
            setup_index,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ProcessKey {
    Agent(String, i64),
    Task(CommandScope),
    Workspace(WorkspaceProcessContext),
}

#[derive(Clone)]
pub(crate) struct WorkspaceProcessHandle {
    target: Arc<Target>,
}

#[derive(Clone)]
pub(crate) struct Monitoring {
    inner: Arc<State>,
}

mod patch_reads;

struct State {
    store: crate::rpc_latency::StoreHandle,
    bus: Bus,
    secrets: SecretSet,
    targets: Mutex<HashMap<ProcessKey, Arc<Target>>>,
    unavailable: Mutex<Option<String>>,
    git_bindings: Mutex<HashMap<Key, String>>,
    git_workspaces: Mutex<HashMap<String, Arc<GitWorkspace>>>,
    git_unavailable: Mutex<Option<String>>,
    project_readbacks: crate::workspace_git::ProjectReadCache,
    patch_reads: patch_reads::PatchReadCache,
    git_base_notices: Mutex<GitBaseNoticeConfig>,
    heavy_thresholds: Mutex<eliot_core::HeavyThresholds>,
}

/// In-memory observe state for one target: open heavy episodes, committed
/// episode keys and the latest native usage.
/// Episodes are keyed by process identity (boot id, pid, start time) so PID
/// reuse never merges two episodes.
#[derive(Debug, Default)]
struct ObserveTracker {
    episodes: HashMap<String, OpenHeavyEpisode>,
    emitted_heavy: HashSet<String>,
    session_usage: Option<SessionUsage>,
}

#[derive(Debug, Default)]
struct OpenHeavyEpisode {
    category: String,
    category_source: String,
    start_ms: i64,
    last_ms: i64,
    first_cpu_ns: Option<u64>,
    last_cpu_ns: Option<u64>,
    peak_rss_bytes: u64,
    exit_code: Option<i32>,
    exited: bool,
    misses: u8,
}

struct Target {
    key: ProcessKey,
    agent: String,
    generation: i64,
    owner: String,
    observer: CustodyObserver,
    sampling: AsyncMutex<()>,
    cache: Mutex<Cache>,
    workspace: Option<WorkspaceProcessContext>,
    observe: Mutex<ObserveTracker>,
    pinned_wake: Mutex<Option<(ProcessIdentity, crate::platform::PinnedProcess)>>,
    turn_progress: Mutex<TurnProgress>,
}

#[derive(Default)]
struct TurnProgress {
    observed: Option<(String, Option<CommandScope>, StallDetector)>,
    pulse: Option<(String, Option<CommandScope>)>,
    pulse_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BackgroundProcessCandidate {
    pub(crate) identity: ProcessIdentity,
    pub(crate) command_line: String,
    pub(crate) command_truncated: bool,
    /// Item id of the completing turn's only tool window containing the process
    /// start; `None` when several windows contain it.
    pub(crate) tool_item: Option<String>,
    /// The binding used the harness's own tool times, not commit times.
    pub(crate) native_times: bool,
}

#[derive(Clone, Default)]
struct Cache {
    snapshot: Option<ProcessSnapshot>,
    sampled_at: Option<i64>,
    error: Option<String>,
}

#[derive(Default)]
struct GitWorkspace {
    probe: AsyncMutex<Option<GitProbe>>,
    cache: Mutex<GitCache>,
    watch: Mutex<WatchSlot>,
}

struct WatchSlot {
    watcher: Option<WorkspaceInvalidation>,
    pending: Option<std::sync::mpsc::Receiver<Result<WorkspaceInvalidation>>>,
    retry_at: Instant,
    active: bool,
}

impl Default for WatchSlot {
    fn default() -> Self {
        Self {
            watcher: None,
            pending: None,
            retry_at: Instant::now(),
            active: false,
        }
    }
}

impl WatchSlot {
    fn healthy(&self) -> bool {
        self.active
            && self
                .watcher
                .as_ref()
                .is_some_and(|watcher| !watcher.is_degraded())
    }

    fn view(&self) -> FilesystemInvalidationView {
        let state = match (self.active, self.watcher.as_ref()) {
            (false, _) => FilesystemInvalidationState::Inactive,
            (true, Some(watcher)) if watcher.is_degraded() => FilesystemInvalidationState::Degraded,
            (true, Some(_)) => FilesystemInvalidationState::Healthy,
            (true, None) => FilesystemInvalidationState::Unavailable,
        };
        FilesystemInvalidationView {
            state,
            retry_after_ms: Some(
                (self.pending.is_none()
                    && matches!(
                        state,
                        FilesystemInvalidationState::Degraded
                            | FilesystemInvalidationState::Unavailable
                    ))
                .then(|| {
                    self.retry_at
                        .saturating_duration_since(Instant::now())
                        .as_millis()
                }),
            ),
        }
    }
}

#[derive(Clone)]
struct GitCache {
    snapshot: Option<GitSnapshot>,
    error: Option<String>,
    last_attempt: Option<Instant>,
    next_attempt: Instant,
    backoff: Duration,
    watched: bool,
    observed_bindings: HashSet<Key>,
    history_cursor: Option<GitHistoryCursor>,
}

impl Default for GitCache {
    fn default() -> Self {
        Self {
            snapshot: None,
            error: None,
            last_attempt: None,
            next_attempt: Instant::now(),
            backoff: SAMPLE_INTERVAL,
            watched: false,
            observed_bindings: HashSet::new(),
            history_cursor: None,
        }
    }
}

struct GitBindingInput {
    key: Key,
    terminal: bool,
    native_closed: bool,
    cursor: u64,
    page: GitHintPage,
    barrier: u64,
}

struct GitGroup {
    baseline: Option<GitBaseline>,
    base_oid: Option<String>,
    base_ref: Option<String>,
    common_dir: Option<String>,
    quiet: bool,
    observe_upstream: bool,
    inputs: Vec<GitBindingInput>,
    edited_paths: Vec<String>,
    paths_complete: bool,
}

fn report_project_readback(
    reporter: &crate::daemon::workers::WorkerReporter,
    event: ProjectReadbackEvent<'_>,
) {
    match event {
        ProjectReadbackEvent::Failed { repository, error } => {
            reporter.project_read_failed(repository, error);
        }
        ProjectReadbackEvent::RevisionSettled { repository, count } => {
            reporter.project_revision_settled(repository, count);
        }
    }
}

impl Monitoring {
    fn git_watch_revision(
        &self,
        workspace: &str,
    ) -> Option<crate::fs_invalidation::FilesystemRevision> {
        let target = self
            .inner
            .git_workspaces
            .lock_recover()
            .get(workspace)
            .cloned()?;
        let watch = target.watch.lock_recover();
        if !watch.active {
            return None;
        }
        watch.watcher.as_ref()?.revision()
    }

    pub(crate) fn new(
        store: crate::rpc_latency::StoreHandle,
        bus: Bus,
        secrets: SecretSet,
    ) -> Self {
        Self {
            inner: Arc::new(State {
                store,
                bus,
                secrets,
                targets: Mutex::new(HashMap::new()),
                unavailable: Mutex::new(None),
                git_bindings: Mutex::new(HashMap::new()),
                git_workspaces: Mutex::new(HashMap::new()),
                git_unavailable: Mutex::new(None),
                project_readbacks: Default::default(),
                patch_reads: Default::default(),
                git_base_notices: Mutex::new(GitBaseNoticeConfig::default()),
                heavy_thresholds: Mutex::new(eliot_core::HeavyThresholds::default()),
            }),
        }
    }

    pub(crate) fn set_git_base_notice_config(&self, config: GitBaseNoticeConfig) {
        *self.inner.git_base_notices.lock_recover() = config;
    }

    pub(crate) fn git_base_notice_config(&self) -> GitBaseNoticeConfig {
        *self.inner.git_base_notices.lock_recover()
    }

    pub(crate) fn mark_unavailable(&self, code: &str) {
        *self.inner.unavailable.lock_recover() = Some(code.to_owned());
    }

    fn mark_available(&self) {
        *self.inner.unavailable.lock_recover() = None;
    }

    fn mark_git_available(&self) {
        *self.inner.git_unavailable.lock_recover() = None;
    }

    /// Install the [daemon] observe thresholds once at startup. Sweeps read
    /// them from memory; the daemon never re-reads the config file per sweep.
    pub(crate) fn set_heavy_thresholds(&self, thresholds: eliot_core::HeavyThresholds) {
        *self.inner.heavy_thresholds.lock_recover() = thresholds;
    }

    /// Keep the latest accepted native session snapshot in the live monitor.
    /// Store remains the readback authority; this cache avoids waiting for a
    /// journal event to refresh usage readback.
    pub(crate) fn record_session_usage(&self, agent: &str, generation: i64, usage: SessionUsage) {
        let Some(target) = self.target(agent, generation) else {
            return;
        };
        let mut tracker = target.observe.lock_recover();
        let newer = tracker.session_usage.as_ref().is_none_or(|current| {
            match (current.observed_at, usage.observed_at) {
                (Some(current), Some(incoming)) => incoming > current,
                (Some(_), None) => false,
                (None, Some(_)) | (None, None) => true,
            }
        });
        if newer {
            tracker.session_usage = Some(usage);
        }
    }

    pub(crate) fn live_session_usage(&self, agent: &str, generation: i64) -> Option<SessionUsage> {
        self.target(agent, generation)?
            .observe
            .lock_recover()
            .session_usage
            .clone()
    }

    pub(crate) async fn prepare_generation(&self, agent: &Agent) -> Result<()> {
        // Router admission already binds the canonical workspace, including on resume.
        let workspace = agent.workspace.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "Git observation requires an admitted workspace",
            )
        })?;
        let mut store = self.inner.store.lock().await;
        let events = store.ensure_process_source(&agent.id, agent.generation, now_ms())?;
        self.inner.bus.publish(&events);
        let events = store.ensure_git_source(&agent.id, agent.generation, workspace, now_ms())?;
        self.inner.bus.publish(&events);
        drop(store);
        self.bind_git_workspace(agent, workspace);
        Ok(())
    }

    /// Rebuild the volatile Git binding for a surviving native generation.
    /// Its process source was admitted before the prior daemon stopped, so
    /// controlled-start validation in `prepare_generation` does not apply.
    pub(crate) async fn adopt_generation(&self, agent: &Agent) -> Result<()> {
        let workspace = agent.workspace.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "Git observation requires an admitted workspace",
            )
        })?;
        let mut store = self.inner.store.lock().await;
        let events = store.ensure_git_source(&agent.id, agent.generation, workspace, now_ms())?;
        self.inner.bus.publish(&events);
        if store
            .read_source_state(&agent.id, agent.generation, "git")?
            .get("state")
            .and_then(Value::as_str)
            != Some("open")
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "adopted Git source is not open",
            ));
        }
        drop(store);
        self.bind_git_workspace(agent, workspace);
        Ok(())
    }

    fn bind_git_workspace(&self, agent: &Agent, workspace: &str) {
        // Registration and retirement take these locks in the same order. Keep
        // the binding visible until its cache slot is installed as one operation.
        let mut bindings = self.inner.git_bindings.lock_recover();
        bindings.insert((agent.id.clone(), agent.generation), workspace.to_owned());
        self.inner
            .git_workspaces
            .lock_recover()
            .entry(workspace.to_owned())
            .or_insert_with(|| Arc::new(GitWorkspace::default()));
    }

    pub(crate) async fn attach(&self, agent: &Agent, observer: CustodyObserver) -> Result<()> {
        let key = ProcessKey::Agent(agent.id.clone(), agent.generation);
        let target = Arc::new(Target {
            key: key.clone(),
            agent: agent.id.clone(),
            generation: agent.generation,
            owner: owner(&agent.id, agent.generation),
            observer,
            sampling: AsyncMutex::new(()),
            cache: Mutex::new(Cache::default()),
            workspace: None,
            observe: Mutex::new(ObserveTracker::default()),
            pinned_wake: Mutex::new(None),
            turn_progress: Mutex::default(),
        });
        {
            let mut targets = self.inner.targets.lock_recover();
            if targets.contains_key(&key) {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "process observation is already attached",
                ));
            }
            targets.insert(key, Arc::clone(&target));
        }
        // A failed read-only probe leaves unknown observation; it does not fail native startup.
        // Controlled startup holds its cleanup gate here. Bound this initial
        // sample, including its Store wait, by the existing sampling cadence.
        // The target stays registered; a timed-out blocking read has no native
        // effect, and its dropped future cannot later commit a stale snapshot.
        let _ = timeout_at(
            Instant::now() + SAMPLE_INTERVAL,
            self.sample_target(&target),
        )
        .await;
        Ok(())
    }

    pub(crate) fn attach_task_progress(&self, runtime: &CommandScope, observer: CustodyObserver) {
        let key = ProcessKey::Task(runtime.clone());
        let target = Arc::new(Target {
            key: key.clone(),
            agent: runtime.task.clone(),
            generation: runtime.r#gen,
            owner: format!("task:{}", runtime.op_id),
            observer,
            sampling: AsyncMutex::new(()),
            cache: Mutex::default(),
            workspace: None,
            observe: Mutex::default(),
            pinned_wake: Mutex::default(),
            turn_progress: Mutex::default(),
        });
        self.inner.targets.lock_recover().insert(key, target);
    }

    pub(crate) fn detach_task_progress(&self, runtime: &CommandScope) {
        self.inner
            .targets
            .lock_recover()
            .remove(&ProcessKey::Task(runtime.clone()));
    }

    pub(crate) fn note_agent_turn_progress(&self, agent: &str, generation: i64, turn: &str) {
        if let Some(target) = self.target(agent, generation) {
            target.turn_progress.lock_recover().note(turn, None);
        }
    }

    pub(crate) fn note_task_turn_progress(
        &self,
        runtime: &CommandScope,
        scope: CommandScope,
        turn: &str,
    ) {
        let key = ProcessKey::Task(runtime.clone());
        let target = self.inner.targets.lock_recover().get(&key).cloned();
        if let Some(target) = target {
            target.turn_progress.lock_recover().note(turn, Some(scope));
        }
    }

    /// Bind the frozen target before its mutator spawns, without creating an Agent
    /// generation/token or installing a native lifecycle source.
    pub(crate) async fn prepare_workspace_process(
        &self,
        context: &WorkspaceProcessContext,
    ) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        let events = store.ensure_workspace_process_source(
            &context.agent,
            context.target_generation,
            now_ms(),
        )?;
        self.inner.bus.publish(&events);
        Ok(())
    }

    pub(crate) async fn workspace_process_unavailable(
        &self,
        context: &WorkspaceProcessContext,
    ) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        let events = store.set_workspace_process_source_status(
            &context.agent,
            context.target_generation,
            "error",
            false,
            now_ms(),
        )?;
        self.inner.bus.publish(&events);
        Ok(())
    }

    pub(crate) async fn attach_workspace_process(
        &self,
        context: WorkspaceProcessContext,
        observer: CustodyObserver,
    ) -> Result<WorkspaceProcessHandle> {
        let key = ProcessKey::Workspace(context.clone());
        let target = Arc::new(Target {
            key: key.clone(),
            agent: context.agent.clone(),
            generation: context.target_generation,
            owner: workspace_owner(&context.agent, context.target_generation),
            observer,
            sampling: AsyncMutex::new(()),
            cache: Mutex::new(Cache::default()),
            workspace: Some(context),
            observe: Mutex::new(ObserveTracker::default()),
            pinned_wake: Mutex::new(None),
            turn_progress: Mutex::default(),
        });
        {
            let mut targets = self.inner.targets.lock_recover();
            if targets.contains_key(&key) {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "workspace process invocation is already observed",
                ));
            }
            targets.insert(key, Arc::clone(&target));
        }
        // Initial sampling is an edge, not just a timer: short setup processes
        // must remain visible even if they exit before the next periodic tick.
        let _ = self.sample_target(&target).await;
        Ok(WorkspaceProcessHandle { target })
    }

    pub(crate) async fn finish_workspace_process(
        &self,
        handle: &WorkspaceProcessHandle,
    ) -> Result<()> {
        {
            let mut targets = self.inner.targets.lock_recover();
            match targets.get(&handle.target.key) {
                Some(current) if !Arc::ptr_eq(current, &handle.target) => {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "workspace observer invocation changed",
                    ));
                }
                Some(_) => {}
                None => {
                    // A timer may have seen departure before wait() supplied its
                    // exact leader exit code. Preserve that final same-identity update.
                    targets.insert(handle.target.key.clone(), Arc::clone(&handle.target));
                }
            }
        }
        self.sample_target(&handle.target).await
    }

    pub(crate) async fn process_put(
        &self,
        agent: &str,
        generation: i64,
        pid: u32,
        role: &str,
    ) -> Result<Value> {
        if pid == 0 || role != "harness" {
            return Err(Error::new(
                ErrorCode::Invalid,
                "process.put requires a nonzero harness PID",
            ));
        }
        let target = self.target(agent, generation).ok_or_else(|| {
            Error::new(
                ErrorCode::StaleGeneration,
                "process observation is not attached for this generation",
            )
        })?;
        let _sampling = target.sampling.lock().await;
        let observer = target.observer.clone();
        let process_owner = target.owner.clone();
        let sampled_at = now_ms();
        let sample = tokio::task::spawn_blocking(move || {
            observer.register_pid(pid, "harness", &process_owner, sampled_at)
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::ProcessObservation,
                "process verification task failed",
            )
        })??;
        if sample.record.owner != target.owner
            || sample.record.identity.pid != pid
            || sample.record.identity.host_boot_id.is_empty()
            || sample.record.identity.start_time == 0
            || sample.record.role != "harness"
            || sample.record.state != ProcessState::Running
            || sample.record.exit_code.is_some()
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "OS observation did not verify a live harness process",
            ));
        }
        {
            let mut store = self.inner.store.lock().await;
            let current = store.get_agent(agent)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "process.put Agent was not found")
            })?;
            if current.generation != generation
                || current.is_terminal()
                || store.get_agent_token(agent, generation)?.is_none()
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "process.put generation is no longer controlled",
                ));
            }
            let events = store.observe_processes(
                agent,
                generation,
                std::slice::from_ref(&sample.record),
                now_ms(),
            )?;
            self.inner.bus.publish(&events);
        }
        serde_json::to_value(sample.record).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "process acknowledgement could not be encoded",
            )
        })
    }

    /// Sample an exiting root before its native stdout is drained. Only the OS
    /// observer determines process facts; failed probes never synthesize an exit.
    pub(crate) async fn sample_generation(&self, agent: &Agent) -> Result<()> {
        self.release_background_wake_pin(&agent.id, agent.generation);
        match self.target(&agent.id, agent.generation) {
            Some(target) => self.sample_target(&target).await,
            None => Ok(()),
        }
    }

    /// Close the OS source after independent readback of the exact local
    /// Job and its exited process records. The reader may still be draining.
    #[cfg(windows)]
    pub(crate) async fn close_exited_generation_job(&self, agent: &Agent) -> Result<bool> {
        let namespace = {
            let store = self.inner.store.lock().await;
            let proof = store.owned_exit_proof(&agent.id, agent.generation)?;
            if proof.process_custody_exited {
                return Ok(true);
            }
            let Some(namespace) = store.exited_agent_job_namespace(&agent.id, agent.generation)?
            else {
                return Ok(false);
            };
            namespace
        };
        let name =
            crate::platform::custody::agent_custody_name(&namespace, &agent.id, agent.generation);
        let closed =
            tokio::task::spawn_blocking(move || crate::platform::windows::named_job_closed(&name))
                .await
                .map_err(|_| {
                    Error::new(ErrorCode::ProcessObservation, "Job readback task failed")
                })??;
        if !closed {
            return Ok(false);
        }
        let mut store = self.inner.store.lock().await;
        if store
            .exited_agent_job_namespace(&agent.id, agent.generation)?
            .as_deref()
            != Some(namespace.as_str())
        {
            return Ok(false);
        }
        let events =
            store.set_process_source_status(&agent.id, agent.generation, "ok", true, now_ms())?;
        self.inner.bus.publish(&events);
        Ok(true)
    }

    pub(crate) fn release_background_wake_pin(&self, agent: &str, generation: i64) {
        if let Some(target) = self.target(agent, generation) {
            *target.pinned_wake.lock_recover() = None;
        }
    }

    /// Fresh-sample `agent`'s custody tree and pick the first running
    /// non-server process still attached to a tool launch of the completing turn.
    pub(crate) async fn inspect_running_background_processes(
        &self,
        agent: &Agent,
        configured_mcp_servers: &[eliot_core::ConfiguredMcpServer],
        context: &eliot_store::BackgroundWakeArmContext,
        secrets: &eliot_core::SecretPolicy,
    ) -> Result<Option<BackgroundProcessCandidate>> {
        let Some(target) = self.target(&agent.id, agent.generation) else {
            return Ok(None);
        };
        if let Err(error) = self.sample_target(&target).await {
            crate::logging::record(
                secrets,
                "daemon.background_wake_sample_failed",
                &[("agent", &agent.id)],
                Some(&error),
            );
            return Ok(None);
        }
        let Some(snapshot) = target.cache.lock_recover().snapshot.clone() else {
            return Ok(None);
        };
        if !snapshot.complete {
            return Ok(None);
        }

        let mut harness_pids: HashMap<u32, u64> = HashMap::new();
        let mut plugin_pids: HashMap<u32, u64> = HashMap::new();
        let mut live_processes = Vec::new();
        let mut sample_starts: HashMap<u32, u64> = HashMap::new();
        for sample in &snapshot.samples {
            if sample.record.state != ProcessState::Running {
                continue;
            }
            sample_starts.insert(
                sample.record.identity.pid,
                sample.record.identity.start_time,
            );
            match sample.record.role.as_str() {
                "harness" => {
                    harness_pids.insert(
                        sample.record.identity.pid,
                        sample.record.identity.start_time,
                    );
                }
                "plugin" => {
                    plugin_pids.insert(
                        sample.record.identity.pid,
                        sample.record.identity.start_time,
                    );
                }
                _ => {}
            }
            if live_processes.len() < 256 {
                live_processes.push((
                    sample.record.identity.pid,
                    sample.record.identity.start_time,
                ));
            }
        }
        if harness_pids.is_empty() {
            let store = self.inner.store.lock().await;
            for record in
                store.list_processes(&owner(&agent.id, agent.generation), None, PAGE_LIMIT)?
            {
                if record.role == "harness" && record.state == ProcessState::Running {
                    harness_pids.insert(record.identity.pid, record.identity.start_time);
                    sample_starts.insert(record.identity.pid, record.identity.start_time);
                    if live_processes.len() < 256 {
                        live_processes.push((record.identity.pid, record.identity.start_time));
                    }
                }
            }
        }
        if harness_pids.is_empty() || live_processes.is_empty() {
            return Ok(None);
        }

        let nodes = tokio::task::spawn_blocking(move || {
            let mut inspected = HashMap::with_capacity(live_processes.len());
            for (pid, start_time) in live_processes {
                if let Some(info) = crate::platform::inspect_process_node(pid, start_time) {
                    inspected.insert(pid, info);
                }
            }
            inspected
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::ProcessObservation,
                "background process inspect failed",
            )
        })?;

        struct QualifiedCandidate<'a> {
            sample: &'a ProcessSample,
            chain: Vec<u32>,
            command_line: String,
            command_truncated: bool,
            binding: ToolBinding,
        }
        let mut qualifying: Vec<QualifiedCandidate<'_>> = Vec::new();
        let mut server_ancestor_pids: HashSet<u32> = HashSet::new();
        // Processes of a call whose declared harness wake covers its whole
        // tree. A descendant started during a later call is covered too.
        let mut harness_tree_pids: HashSet<u32> = HashSet::new();

        for sample in &snapshot.samples {
            if sample.record.role != "child" || sample.record.state != ProcessState::Running {
                continue;
            }
            if context.woken.contains(&sample.record.identity) {
                continue;
            }
            let Some(proc_start_ms) =
                crate::platform::process_start_unix_ms(sample.record.identity.start_time)
            else {
                continue;
            };
            let containing = containing_tool_windows(proc_start_ms, &context.tool_windows);
            if !containing.is_empty()
                && containing
                    .iter()
                    .all(|window| window.harness_wake_covers_tree)
            {
                harness_tree_pids.insert(sample.record.identity.pid);
                continue;
            }
            if containing.iter().any(|window| window.harness_waiting) {
                continue;
            }
            let Some(chain) = harness_descendant_chain(
                sample.record.identity.pid,
                sample.record.identity.start_time,
                &nodes,
                &sample_starts,
                &harness_pids,
                &plugin_pids,
            ) else {
                continue;
            };
            let Some(node) = nodes.get(&sample.record.identity.pid) else {
                continue;
            };
            if eliot_core::is_harness_owned_process(
                node.image_path.as_deref(),
                &node.argv,
                node.command_line.as_deref(),
                configured_mcp_servers,
            ) {
                continue;
            }
            let declared_server = context.declared_pids.contains(&sample.record.identity.pid)
                || matches_declared_command(node, &context.declared_commands);
            if declared_server {
                server_ancestor_pids.extend(chain);
                continue;
            }
            let launching: Vec<_> = context
                .tool_windows
                .iter()
                .filter(|window| {
                    window.command.as_deref().is_some_and(|command| {
                        (tool_window_contains(proc_start_ms, window)
                            && process_matches_tool_launch(node, command))
                            || chain.iter().any(|pid| {
                                crate::platform::process_start_unix_ms(sample_starts[pid])
                                    .is_some_and(|start| tool_window_contains(start, window))
                                    && process_matches_tool_launch(&nodes[pid], command)
                            })
                    })
                })
                .collect();
            let Some(binding) = tool_binding(&launching) else {
                continue;
            };
            let (command_line, command_truncated) =
                format_process_command_line(node, sample.record.identity.pid, secrets);
            qualifying.push(QualifiedCandidate {
                sample,
                chain,
                command_line,
                command_truncated,
                binding,
            });
        }

        qualifying.retain(|candidate| {
            !server_ancestor_pids.contains(&candidate.sample.record.identity.pid)
                && !candidate
                    .chain
                    .iter()
                    .any(|pid| harness_tree_pids.contains(pid))
        });
        let qualifying_pids: HashSet<u32> = qualifying
            .iter()
            .map(|candidate| candidate.sample.record.identity.pid)
            .collect();
        qualifying.retain(|candidate| {
            !candidate
                .chain
                .iter()
                .any(|pid| qualifying_pids.contains(pid))
        });

        // Prefer the oldest attached survivor of the newest call
        // when a shell runtime (Git Bash) does not keep Windows parent links.
        let Some(winner) = qualifying.into_iter().max_by_key(|candidate| {
            (
                candidate.binding.started_at,
                std::cmp::Reverse(candidate.sample.record.identity.start_time),
                std::cmp::Reverse(candidate.sample.record.identity.pid),
            )
        }) else {
            return Ok(None);
        };

        Ok(Some(BackgroundProcessCandidate {
            identity: winner.sample.record.identity.clone(),
            command_line: winner.command_line,
            command_truncated: winner.command_truncated,
            tool_item: winner.binding.item_id,
            native_times: winner.binding.native_times,
        }))
    }

    /// Open a query handle to the exact identity. The caller installs it only
    /// after the wake commits; dropping it closes the handle.
    pub(crate) async fn pin_background_process(
        &self,
        identity: &ProcessIdentity,
    ) -> Option<crate::platform::PinnedProcess> {
        let identity = identity.clone();
        tokio::task::spawn_blocking(move || crate::platform::pin_process(&identity))
            .await
            .ok()
            .flatten()
    }

    pub(crate) fn install_background_wake_pin(
        &self,
        agent: &str,
        generation: i64,
        identity: &ProcessIdentity,
        pinned: crate::platform::PinnedProcess,
    ) {
        if let Some(target) = self.target(agent, generation) {
            *target.pinned_wake.lock_recover() = Some((identity.clone(), pinned));
        }
    }

    /// Observe live/exit status for one armed background-process wake, reading
    /// any pinned kernel handle first so exact exit codes are retained even if
    /// the parent harness already closed its child handle.
    pub(crate) async fn check_background_wake_process(
        &self,
        agent: &Agent,
        identity: &ProcessIdentity,
        force_sample: bool,
    ) -> Result<Option<ProcessRecord>> {
        let target = self.target(&agent.id, agent.generation);
        let pin_poll = target.as_ref().and_then(|target| {
            let guard = target.pinned_wake.lock_recover();
            guard
                .as_ref()
                .filter(|(pinned_id, _)| pinned_id == identity)
                .map(|(_, pinned)| pinned.poll_exit())
        });
        if let Some((ProcessState::Exited, exit_code)) = pin_poll {
            let record = ProcessRecord {
                identity: identity.clone(),
                owner: owner(&agent.id, agent.generation),
                role: "child".to_owned(),
                state: ProcessState::Exited,
                exit_code,
                updated_at: now_ms(),
            };
            {
                let mut store = self.inner.store.lock().await;
                let events = store.observe_processes(
                    &agent.id,
                    agent.generation,
                    std::slice::from_ref(&record),
                    record.updated_at,
                )?;
                self.inner.bus.publish(&events);
            }
            if let Some(target) = target {
                let mut guard = target.pinned_wake.lock_recover();
                if guard
                    .as_ref()
                    .is_some_and(|(pinned_id, _)| pinned_id == identity)
                {
                    *guard = None;
                }
            }
            return Ok(Some(record));
        }
        if let Some((ProcessState::Running, _)) = pin_poll {
            return Ok(Some(self.wake_process_record(
                agent,
                identity,
                ProcessState::Running,
                None,
            )));
        }
        // No usable handle (daemon restart, missing target or failed pin):
        // probe the exact identity directly instead of trusting sampling.
        let probe_identity = identity.clone();
        let alive = tokio::task::spawn_blocking(move || {
            crate::platform::exact_process_alive(&probe_identity)
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::ProcessObservation,
                "background process probe failed",
            )
        })?;
        match alive {
            Ok(true) => {
                if let Some(target) = target
                    && target.pinned_wake.lock_recover().is_none()
                    && let Some(pinned) = self.pin_background_process(identity).await
                {
                    *target.pinned_wake.lock_recover() = Some((identity.clone(), pinned));
                }
                Ok(Some(self.wake_process_record(
                    agent,
                    identity,
                    ProcessState::Running,
                    None,
                )))
            }
            Ok(false) => {
                let recorded = self.inner.store.lock().await.agent_wake_process(
                    &agent.id,
                    agent.generation,
                    identity,
                )?;
                let exit_code = recorded
                    .filter(|record| record.state == ProcessState::Exited)
                    .and_then(|record| record.exit_code);
                Ok(Some(self.wake_process_record(
                    agent,
                    identity,
                    ProcessState::Exited,
                    exit_code,
                )))
            }
            Err(_) => {
                if force_sample && let Some(target) = target {
                    let _ = self.sample_target(&target).await;
                }
                let store = self.inner.store.lock().await;
                store.agent_wake_process(&agent.id, agent.generation, identity)
            }
        }
    }

    fn wake_process_record(
        &self,
        agent: &Agent,
        identity: &ProcessIdentity,
        state: ProcessState,
        exit_code: Option<i32>,
    ) -> ProcessRecord {
        ProcessRecord {
            identity: identity.clone(),
            owner: owner(&agent.id, agent.generation),
            role: "child".to_owned(),
            state,
            exit_code,
            updated_at: now_ms(),
        }
    }

    pub(crate) async fn view(&self, agent: &Agent) -> Result<ObservationView> {
        let store = self.inner.store.lock().await;
        let facts = Self::read_observation_facts(&store, agent)?;
        drop(store);
        Ok(self.render_observation(&facts))
    }

    pub(crate) fn read_observation_facts(store: &Store, agent: &Agent) -> Result<ObservationFacts> {
        let processes =
            store.list_processes(&owner(&agent.id, agent.generation), None, PAGE_LIMIT)?;
        let last_model_progress = store.last_model_progress(&agent.id, agent.generation)?;
        let sources = store.list_source_states(&agent.id, agent.generation);
        let workspace = Self::read_workspace_facts(store, agent);
        let git = Self::read_git_facts(store, agent);
        let cacheable = sources.is_ok()
            && workspace.is_ok()
            && (agent.workspace.is_none() || git.as_ref().is_ok_and(|facts| facts.source_checked));
        Ok(ObservationFacts {
            id: agent.id.clone(),
            generation: agent.generation,
            state: agent.state,
            processes,
            last_model_progress,
            source_healthy: sources.ok().and_then(native_sources_healthy),
            workspace,
            git,
            cacheable,
        })
    }

    pub(crate) fn render_observation(&self, facts: &ObservationFacts) -> ObservationView {
        let cache = self
            .target(&facts.id, facts.generation)
            .map(|target| target.cache.lock_recover().clone())
            .unwrap_or_default();
        let unavailable = self.inner.unavailable.lock_recover().clone();
        let mut processes = facts.processes.clone();
        refresh_process_timestamps(&mut processes, &cache);
        let now = now_ms();
        let workspace = match &facts.workspace {
            Ok(workspace) => workspace
                .as_ref()
                .map(|workspace| self.render_workspace(&facts.id, workspace)),
            Err(error) => Some(WorkspaceView::unavailable(error.code.as_str().to_owned())),
        };
        let git = facts
            .git
            .as_ref()
            .map_err(Clone::clone)
            .and_then(|git| self.render_git(git))
            .unwrap_or_else(|error| GitView::error(error.code.as_str()));
        ObservationView::Data(Box::new(ObservationData {
            processes_truncated: processes.len() == PAGE_LIMIT,
            processes,
            stats: stats_view(&cache, unavailable, now),
            liveness: LivenessView {
                state: facts.state,
                last_model_progress: facts.last_model_progress,
                age_ms: facts.last_model_progress.and_then(|at| age_ms(now, at)),
                clock_regressed: facts.last_model_progress.is_some_and(|at| at > now),
                basis: LivenessBasis::CommittedNativeFacts,
                source_healthy: facts.source_healthy,
            },
            workspace,
            git,
        }))
    }

    /// Workspace observation names the retained preparation target even
    /// when its generation is ahead of the Agent's native generation.
    fn read_workspace_facts(store: &Store, agent: &Agent) -> Result<Option<WorkspaceFacts>> {
        let Some(preparation) = store.get_workspace(&agent.id)? else {
            return Ok(None);
        };
        let generation = preparation.target_generation;
        let processes =
            store.list_processes(&workspace_owner(&agent.id, generation), None, PAGE_LIMIT)?;
        let source = store
            .list_source_states(&agent.id, generation)?
            .into_iter()
            .find(|state| state.get("source").and_then(Value::as_str) == Some("workspace_process"))
            .map(serde_json::from_value::<SourceState>)
            .transpose()
            .map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "invalid workspace source-state projection",
                )
            })?;
        Ok(Some(WorkspaceFacts {
            generation,
            phase: preparation.phase,
            setup_index: preparation.setup_index,
            processes,
            source,
        }))
    }

    fn render_workspace(&self, agent: &str, facts: &WorkspaceFacts) -> WorkspaceView {
        let cache = self.workspace_cache(agent, facts.generation);
        let mut processes = facts.processes.clone();
        refresh_process_timestamps(&mut processes, &cache);
        let unavailable = self.inner.unavailable.lock_recover().clone();
        WorkspaceView::Data(Box::new(WorkspaceObservation {
            owner: workspace_owner(agent, facts.generation),
            target_generation: facts.generation,
            phase: facts.phase,
            setup_index: facts.setup_index,
            processes_truncated: processes.len() == PAGE_LIMIT,
            processes,
            stats: stats_view(&cache, unavailable, now_ms()),
            source: facts.source.clone(),
        }))
    }

    fn workspace_cache(&self, agent: &str, generation: i64) -> Cache {
        let targets: Vec<_> = self
            .inner
            .targets
            .lock_recover()
            .values()
            .filter(|target| {
                target.workspace.is_some()
                    && target.agent == agent
                    && target.generation == generation
            })
            .cloned()
            .collect();
        if targets.is_empty() {
            return Cache::default();
        }
        let mut snapshot = ProcessSnapshot {
            samples: Vec::new(),
            complete: true,
        };
        let mut sampled_at: Option<i64> = None;
        let mut error = None;
        let mut identities = HashSet::new();
        for target in targets {
            let cache = target.cache.lock_recover();
            if let Some(at) = cache.sampled_at {
                sampled_at = Some(sampled_at.map_or(at, |previous| previous.min(at)));
            }
            error = error.or_else(|| cache.error.clone());
            if let Some(current) = &cache.snapshot {
                snapshot.complete &= current.complete;
                for sample in &current.samples {
                    if identities.insert(sample.record.identity.clone())
                        && snapshot.samples.len() < PAGE_LIMIT
                    {
                        snapshot.samples.push(sample.clone());
                    } else {
                        snapshot.complete = false;
                    }
                }
            } else {
                snapshot.complete = false;
                error.get_or_insert_with(|| "workspace_process_unsampled".to_owned());
            }
        }
        Cache {
            snapshot: Some(snapshot),
            sampled_at,
            error,
        }
    }

    pub(crate) fn refresh_process_timestamps(
        &self,
        agent: &str,
        generation: i64,
        scope: &str,
        processes: &mut [ProcessRecord],
    ) {
        let cache = if scope == "workspace" {
            self.workspace_cache(agent, generation)
        } else {
            self.target(agent, generation)
                .map(|target| target.cache.lock_recover().clone())
                .unwrap_or_default()
        };
        refresh_process_timestamps(processes, &cache);
    }

    pub(crate) async fn git_view(&self, agent: &Agent) -> Result<GitView> {
        let store = self.inner.store.lock().await;
        let facts = Self::read_git_facts(&store, agent)?;
        drop(store);
        self.render_git(&facts)
    }

    fn read_git_facts(store: &Store, agent: &Agent) -> Result<GitFacts> {
        let workspace = agent.workspace.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "Git observation requires an admitted workspace",
            )
        })?;
        let baseline = store.git_baseline(workspace)?;
        let edits = store.list_agent_edits(&agent.id, agent.generation, None, PAGE_LIMIT)?;
        let source = store.read_source_state(&agent.id, agent.generation, "git");
        let source_checked = source.is_ok()
            || source.as_ref().err().is_some_and(|error| {
                error.code == ErrorCode::SourceIntegrity
                    && error.message.as_str() == "source has no committed state"
            });
        let source = source
            .ok()
            .map(serde_json::from_value::<MonitoringSourceState>)
            .transpose()
            .map_err(|_| Error::new(ErrorCode::Internal, "invalid Git source-state projection"))?;
        Ok(GitFacts {
            workspace: workspace.to_owned(),
            baseline,
            edits,
            source,
            source_checked,
        })
    }

    fn render_git(&self, facts: &GitFacts) -> Result<GitView> {
        let workspace = facts.workspace.as_str();
        let target = self
            .inner
            .git_workspaces
            .lock_recover()
            .get(workspace)
            .cloned();
        let cache = target
            .as_ref()
            .map(|target| target.cache.lock_recover().clone())
            .unwrap_or_default();
        let (invalidation, quiet_watch) = target.as_ref().map_or_else(
            || (FilesystemInvalidationView::inactive(), false),
            |target| {
                let watch = target.watch.lock_recover();
                let quiet = watch.healthy()
                    && watch
                        .watcher
                        .as_ref()
                        .is_some_and(|watcher| !watcher.is_dirty());
                (watch.view(), quiet)
            },
        );
        let unavailable = self.inner.git_unavailable.lock_recover().clone();
        let snapshot = cache.snapshot.as_ref();
        let sampled_at = snapshot.map(|snapshot| snapshot.observed_at);
        let now = now_ms();
        let age = sampled_at.and_then(|at| age_ms(now, at));
        let clock_regressed = sampled_at.is_some_and(|at| at > now);
        let ttl_ms = if quiet_watch && cache.watched {
            QUIET_GIT_TTL_MS
        } else {
            SAMPLE_TTL_MS
        };
        let stale = unavailable.is_some()
            || cache.error.is_some()
            || clock_regressed
            || age.is_some_and(|age| age > ttl_ms);
        let value = GitView::Data(Box::new(GitObservation {
            available: snapshot.is_some() && !stale,
            workspace: workspace.to_owned(),
            observed_at: sampled_at,
            age_ms: age,
            ttl_ms,
            clock_regressed,
            retry_after_ms: cache
                .next_attempt
                .saturating_duration_since(Instant::now())
                .as_millis(),
            filesystem_invalidation: invalidation,
            head: snapshot.and_then(|snapshot| snapshot.head.clone()),
            branch: snapshot.and_then(|snapshot| snapshot.branch.clone()),
            dirty: snapshot.map(|snapshot| snapshot.dirty.clone()),
            commits: snapshot.map(|snapshot| snapshot.commits.clone()),
            complete: snapshot.map(|snapshot| snapshot.complete),
            history_complete: snapshot.map(|snapshot| snapshot.history_complete),
            history_gap: snapshot.map(|snapshot| snapshot.history_gap),
            base_oid: snapshot.and_then(|snapshot| snapshot.base_oid.clone()),
            committed_paths: snapshot.map(|snapshot| snapshot.committed_paths.clone()),
            base_complete: snapshot.map(|snapshot| snapshot.base_complete),
            line_counts: snapshot.and_then(|snapshot| {
                let work = snapshot.work.as_ref()?;
                if !work.available {
                    return None;
                }
                Some(ChildRunLineCounts {
                    files_changed: work.files_changed?,
                    insertions: work.insertions?,
                    deletions: work.deletions?,
                })
            }),
            baseline: facts.baseline.clone(),
            edits_truncated: facts.edits.len() == PAGE_LIMIT,
            edits: facts.edits.clone(),
            source: facts.source.clone(),
            error: unavailable.or(cache.error),
        }));
        self.check_git_value(
            serde_json::to_value(&value)
                .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode Git observation"))?,
        )?;
        Ok(value)
    }

    fn check_git_value(&self, mut value: Value) -> Result<()> {
        let secrets: Vec<_> = self.inner.secrets.lock_recover().iter().cloned().collect();
        if crate::redaction::redact_value(&mut value, &secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Git observation contains a known credential",
            ));
        }
        Ok(())
    }

    pub(crate) async fn run(
        self,
        mut shutdown: watch::Receiver<bool>,
        reporter: crate::daemon::workers::WorkerReporter,
    ) -> Result<()> {
        let mut ticks = interval(SAMPLE_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        reporter.running("monitor");
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                _ = ticks.tick() => {
                    self.sample_all().await;
                    self.mark_available();
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
        self.sample_all().await;
        Ok(())
    }

    pub(crate) async fn finish_git(&self) {
        self.inner.project_readbacks.clear();
        // Finish cursor/gap bookkeeping even when the Git task failed or was cancelled.
        self.finish_git_unavailable().await;
        self.release_inactive_watchers(&HashSet::new(), true);
    }

    pub(crate) fn mark_git_unavailable(&self, code: &str) {
        self.inner.project_readbacks.clear();
        *self.inner.git_unavailable.lock_recover() = Some(code.to_owned());
        self.release_inactive_watchers(&HashSet::new(), true);
    }

    pub(crate) async fn project_readbacks(
        &self,
        registrations: &mut [eliot_core::api::ProjectRegistrationView],
        single: bool,
        include_git_state: bool,
        reporter: &crate::daemon::workers::WorkerReporter,
    ) {
        let unavailable = self.inner.git_unavailable.lock_recover().is_some();
        self.inner
            .project_readbacks
            .apply(
                registrations,
                single,
                include_git_state,
                unavailable,
                &|event| report_project_readback(reporter, event),
            )
            .await;
    }

    pub(crate) async fn run_git(
        self,
        shutdown: watch::Receiver<bool>,
        reporter: crate::daemon::workers::WorkerReporter,
    ) -> Result<()> {
        tokio::try_join!(
            self.clone()
                .run_workspace_git(shutdown.clone(), reporter.clone()),
            self.run_project_readbacks(shutdown, reporter),
        )?;
        Ok(())
    }

    pub(crate) async fn run_project_readbacks(
        &self,
        mut shutdown: watch::Receiver<bool>,
        reporter: crate::daemon::workers::WorkerReporter,
    ) -> Result<()> {
        let mut ticks = interval(SAMPLE_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut next = Instant::now();
        let cache = &self.inner.project_readbacks;
        while !*shutdown.borrow() {
            tokio::select! {
                _ = ticks.tick() => {}
                _ = cache.changed() => {}
                _ = shutdown.changed() => break,
            }
            // Coalesce watcher activity and retry unavailable or missed
            // observations on the existing bounded Git sampling cadence.
            tokio::select! {
                _ = sleep_until(next) => {}
                _ = shutdown.changed() => break,
            }
            next = Instant::now() + SAMPLE_INTERVAL;
            let refresh = async {
                let registrations = self.inner.store.lock().await.list_project_registrations(
                    "owner",
                    None,
                    crate::router::PAGE_MAX,
                )?;
                crate::workspace_git::WorkspaceGit::refresh_project_readbacks(
                    cache,
                    &registrations,
                    &|event| report_project_readback(&reporter, event),
                )
                .await;
                Ok::<_, Error>(())
            };
            tokio::select! {
                result = refresh => result?,
                _ = shutdown.changed() => break,
            }
        }
        cache.clear();
        Ok(())
    }

    async fn run_workspace_git(
        self,
        mut shutdown: watch::Receiver<bool>,
        reporter: crate::daemon::workers::WorkerReporter,
    ) -> Result<()> {
        let mut ticks = interval(SAMPLE_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // A bound Agent's native stream closing makes its binding final:
        // read it now instead of at the next tick, so a stopped Agent's Git
        // source closes (and `agent.delete` stops answering busy) promptly.
        let mut committed = Some(self.inner.bus.subscribe());
        self.mark_git_available();
        reporter.running("git_sampler");
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                _ = ticks.tick() => self.sample_git(false).await,
                event = async { committed.as_mut().expect("guarded receiver").recv().await },
                    if committed.is_some() =>
                {
                    match event {
                        Ok(event) if self.closes_git_binding(&event) => self.sample_git(false).await,
                        Ok(_) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            self.sample_git(false).await;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => committed = None,
                    }
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
        self.sample_git(true).await;
        Ok(())
    }

    /// The committed `source.closed` of a Git-bound Agent's native stream.
    fn closes_git_binding(&self, event: &eliot_core::Event) -> bool {
        event.kind == "source.closed"
            && event.data.get("source").and_then(Value::as_str) == Some("stream")
            && event.agent.as_deref().is_some_and(|agent| {
                self.inner
                    .git_bindings
                    .lock_recover()
                    .keys()
                    .any(|(bound, generation)| {
                        bound == agent && event.generation.is_none_or(|g| g == *generation)
                    })
            })
    }

    async fn git_inputs(&self) -> Result<HashMap<String, GitGroup>> {
        let observe_upstream = self.git_base_notice_config().enabled;
        let bindings = self.inner.git_bindings.lock_recover().clone();
        // Deterministic chunk order so the per-acquisition bound does not
        // depend on `HashMap` iteration order.
        let mut ordered: Vec<(Key, String)> = bindings.into_iter().collect();
        ordered.sort_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
        let mut groups: HashMap<String, GitGroup> = HashMap::new();
        let mut retired = Vec::new();
        // Bounded snapshot per Store mutex acquisition: each chunk shares one
        // high-water barrier, keeping generation/source/cursor fields exact
        // while filesystem and native probe work stays outside the lock.
        for chunk in ordered.chunks(GIT_INPUTS_PER_SNAPSHOT) {
            let store = self.inner.store.lock().await;
            let barrier = u64::try_from(store.high_water()?)
                .map_err(|_| Error::new(ErrorCode::Internal, "Git high-water is invalid"))?;
            for (key, workspace) in chunk {
                let Some(current) = store.get_agent(&key.0)? else {
                    retired.push(key.clone());
                    continue;
                };
                if key.1 > current.generation {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "Git generation is not committed",
                    ));
                }
                let historical = key.1 < current.generation;
                // A committed generation advance fences and closes the old native
                // stream. Historical hints retain their original generation key.
                let native_closed = historical
                    || store
                        .read_source_state(&key.0, key.1, "stream")?
                        .get("state")
                        .and_then(Value::as_str)
                        == Some("closed");
                let group = match groups.entry(workspace.to_owned()) {
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let (edited_paths, paths_complete) =
                            store.git_edit_paths(workspace, PAGE_LIMIT)?;
                        let retained = store.get_workspace_by_path(workspace)?;
                        entry.insert(GitGroup {
                            baseline: store.git_baseline(workspace)?,
                            base_oid: retained.as_ref().map(|row| row.base_oid.clone()),
                            base_ref: retained.as_ref().and_then(|row| row.base_ref.clone()),
                            common_dir: retained.map(|row| row.repo_common_dir),
                            quiet: true,
                            observe_upstream: false,
                            inputs: Vec::new(),
                            edited_paths,
                            paths_complete,
                        })
                    }
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                };
                let cursor = store.git_cursor(&key.0, key.1)?;
                let page = store.git_hint_page(&key.0, key.1, cursor, PAGE_LIMIT)?;
                group.quiet &= current.state == eliot_core::AgentState::Idle && !historical;
                group.observe_upstream |=
                    observe_upstream && !historical && current.receives_git_base_notices();
                group.inputs.push(GitBindingInput {
                    key: key.clone(),
                    terminal: historical || current.is_terminal(),
                    native_closed,
                    cursor,
                    page,
                    barrier,
                });
            }
        }
        let mut bindings = self.inner.git_bindings.lock_recover();
        for key in retired {
            bindings.remove(&key);
        }
        Ok(groups)
    }

    async fn git_probe_paths(
        &self,
        workspace: &str,
        group: &GitGroup,
        final_flush: bool,
    ) -> Result<(Vec<String>, bool)> {
        let mut paths: HashSet<String> = group.edited_paths.iter().cloned().collect();
        let mut complete = group.paths_complete;
        for input in &group.inputs {
            let mut page = input.page.clone();
            let final_binding = (input.terminal || final_flush) && input.native_closed;
            let mut cursor = input.cursor;
            loop {
                let page_input = GitBindingInput {
                    key: input.key.clone(),
                    terminal: input.terminal,
                    native_closed: input.native_closed,
                    cursor,
                    page,
                    barrier: input.barrier,
                };
                let (hints, _) = verified_file_hints(workspace, &page_input);
                self.check_git_value(serde_json::to_value(&hints).map_err(|_| {
                    Error::new(ErrorCode::Internal, "Git hints could not be encoded")
                })?)?;
                for hint in hints {
                    if paths.contains(&hint.path) {
                        continue;
                    }
                    if paths.len() == PAGE_LIMIT {
                        complete = false;
                    } else {
                        paths.insert(hint.path);
                    }
                }
                if !final_binding || page_input.page.through >= input.barrier {
                    break;
                }
                if page_input.page.through <= cursor {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Git hint cursor did not advance",
                    ));
                }
                cursor = page_input.page.through;
                page = {
                    let store = self.inner.store.lock().await;
                    store.git_hint_page(&input.key.0, input.key.1, cursor, PAGE_LIMIT)?
                };
            }
        }
        let mut paths: Vec<_> = paths.into_iter().collect();
        paths.sort_unstable();
        Ok((paths, complete))
    }

    fn release_inactive_watchers(&self, live: &HashSet<String>, discard_pending: bool) {
        let targets: Vec<_> = self
            .inner
            .git_workspaces
            .lock_recover()
            .iter()
            .filter(|(workspace, _)| !live.contains(*workspace))
            .map(|(_, target)| Arc::clone(target))
            .collect();
        for target in targets {
            let retired = {
                let mut slot = target.watch.lock_recover();
                slot.active = false;
                let result = slot.pending.as_ref().map(|pending| pending.try_recv());
                if matches!(
                    &result,
                    Some(Ok(_)) | Some(Err(std::sync::mpsc::TryRecvError::Disconnected))
                ) {
                    slot.pending = None;
                }
                let pending = if discard_pending {
                    slot.pending.take()
                } else {
                    None
                };
                (slot.watcher.take(), result, pending)
            };
            drop(retired);
        }
    }

    fn retire_git_workspaces(&self) {
        let retired = {
            let bindings = self.inner.git_bindings.lock_recover();
            let needed: HashSet<_> = bindings.values().collect();
            let mut workspaces = self.inner.git_workspaces.lock_recover();
            let mut retired = Vec::new();
            workspaces.retain(|workspace, target| {
                if needed.contains(workspace) {
                    return true;
                }
                // Retain the last Arc until outside both maps: dropping a watcher
                // or a completed pending registration can stop backend threads.
                retired.push(Arc::clone(target));
                false
            });
            retired
        };
        drop(retired);
    }

    fn update_watcher(
        target: &GitWorkspace,
        workspace: &str,
        common_dir: Option<&str>,
        live: bool,
    ) -> (bool, bool) {
        let (dirty, healthy, registration, retired) = {
            let mut slot = target.watch.lock_recover();
            slot.active = live;
            let mut retired = None;
            match slot.pending.as_ref().map(|pending| pending.try_recv()) {
                Some(Ok(result)) => {
                    slot.pending = None;
                    if let Ok(watcher) = result {
                        if live {
                            slot.watcher = Some(watcher);
                        } else {
                            retired = Some(watcher);
                        }
                    }
                }
                Some(Err(std::sync::mpsc::TryRecvError::Disconnected)) => slot.pending = None,
                _ => {}
            }
            let dirty = live
                && slot
                    .watcher
                    .as_ref()
                    .is_some_and(WorkspaceInvalidation::take_dirty);
            let retry = live
                && slot.pending.is_none()
                && Instant::now() >= slot.retry_at
                && slot
                    .watcher
                    .as_ref()
                    .is_none_or(WorkspaceInvalidation::is_degraded);
            let registration = if retry {
                slot.retry_at = Instant::now() + WATCH_RETRY;
                let (sender, receiver) = std::sync::mpsc::sync_channel(1);
                slot.pending = Some(receiver);
                Some(sender)
            } else {
                None
            };
            if !live || retry {
                retired = slot.watcher.take().or(retired);
            }
            (dirty, slot.healthy(), registration, retired)
        };
        drop(retired);
        if let Some(sender) = registration {
            let workspace = workspace.to_owned();
            let common_dir = common_dir.map(str::to_owned);
            // Registration may block in recursive filesystem I/O. Its detached
            // thread never holds Tokio shutdown, Store, cache, or watcher locks.
            if std::thread::Builder::new()
                .name("eliot-fs-watch".to_owned())
                .spawn(move || {
                    let _ = sender.send(watch_checkout(&workspace, common_dir.as_deref()));
                })
                .is_err()
            {
                target.watch.lock_recover().pending = None;
            }
        }
        (dirty, healthy)
    }

    async fn sample_git(&self, final_flush: bool) {
        let groups = match self.git_inputs().await {
            Ok(groups) => groups,
            Err(error) => {
                self.release_inactive_watchers(&HashSet::new(), false);
                self.note_git_read_error(error.code.as_str());
                self.retire_git_workspaces();
                return;
            }
        };
        let live_workspaces: HashSet<_> = groups
            .iter()
            .filter(|(_, group)| group.inputs.iter().any(|input| !input.terminal))
            .map(|(workspace, _)| workspace.clone())
            .collect();
        self.release_inactive_watchers(&live_workspaces, false);
        for (workspace, group) in groups {
            let target = self
                .inner
                .git_workspaces
                .lock_recover()
                .entry(workspace.clone())
                .or_insert_with(|| Arc::new(GitWorkspace::default()))
                .clone();
            let (dirty, healthy) = Self::update_watcher(
                &target,
                &workspace,
                group.common_dir.as_deref(),
                live_workspaces.contains(&workspace),
            );
            let (due, earliest, quiet, history_cursor) = {
                let mut cache = target.cache.lock_recover();
                let earliest = cache.last_attempt.map(|at| at + SAMPLE_INTERVAL);
                if dirty && cache.error.is_none() {
                    // Keep this invalidation if the two-second floor defers this pass.
                    cache.watched = false;
                }
                let quiet = healthy
                    && group.quiet
                    && cache.watched
                    && cache.error.is_none()
                    && cache
                        .last_attempt
                        .is_some_and(|at| at.elapsed() < QUIET_GIT_RECONCILE)
                    && group.inputs.iter().all(|input| {
                        input.page.events.is_empty() && cache.observed_bindings.contains(&input.key)
                    });
                let same_bindings = cache.observed_bindings.len() == group.inputs.len()
                    && group
                        .inputs
                        .iter()
                        .all(|input| cache.observed_bindings.contains(&input.key));
                let history_cursor = cache.history_cursor.clone().filter(|_| same_bindings);
                (cache.next_attempt, earliest, quiet, history_cursor)
            };
            // A binding's final read (terminal generation, native stream
            // closed) is what closes its Git source. Like the shutdown flush
            // it bypasses error backoff: a workspace that is not a Git
            // repository (a chat directory) otherwise backs off to 30 s and
            // holds a stopped Agent's custody for that long.
            let final_read = final_flush
                || group
                    .inputs
                    .iter()
                    .any(|input| input.terminal && input.native_closed);
            if (!final_read && (quiet || Instant::now() < due))
                || (!final_flush && earliest.is_some_and(|earliest| Instant::now() < earliest))
            {
                continue;
            }
            if final_flush && let Some(earliest) = earliest {
                // A final read may bypass error backoff, but never the minimum probe interval.
                sleep_until(earliest).await;
            }
            let started = Instant::now();
            {
                let mut cache = target.cache.lock_recover();
                cache.last_attempt = Some(started);
                cache.watched = false;
            }
            let result = async {
                let (edited_paths, paths_complete) = self
                    .git_probe_paths(&workspace, &group, final_flush)
                    .await?;
                let mut probe = target.probe.lock().await;
                if probe.is_none() {
                    *probe = Some(GitProbe::new()?);
                }
                let (mut snapshot, next_history) = probe
                    .as_ref()
                    .expect("initialized Git probe")
                    .probe_history_page(
                        &workspace,
                        group.baseline.as_ref(),
                        group.base_oid.as_deref(),
                        &edited_paths,
                        now_ms(),
                        history_cursor.as_ref(),
                    )
                    .await?;
                if !paths_complete {
                    snapshot.complete = false;
                    snapshot.history_complete = false;
                    snapshot.history_gap = true;
                }
                if group.observe_upstream
                    && !final_flush
                    && let Some(branch) = snapshot.branch.as_deref()
                    && branch.len() <= 256
                    && eliot_core::api::valid_diff_path(branch)
                    && let Ok(checkout) =
                        DiffCheckout::open(&workspace, group.common_dir.as_deref())
                    && checkout.head().ok().as_ref() == snapshot.head.as_ref()
                    && snapshot.head.is_some()
                    && let Ok(tip) = checkout.origin_default()
                    && tip.branch() != Some(branch)
                    && self.check_git_value(serde_json::json!(tip)).is_ok()
                {
                    snapshot.upstream_dependency = group
                        .base_ref
                        .as_deref()
                        .zip(group.base_oid.as_deref())
                        .and_then(|(base, oid)| checkout.base_dependency(base, oid))
                        .filter(|dependency| {
                            self.check_git_value(serde_json::json!(dependency)).is_ok()
                        });
                    snapshot.upstream = Some(tip);
                }
                self.check_git_value(serde_json::to_value(&snapshot).map_err(|_| {
                    Error::new(ErrorCode::Internal, "Git snapshot could not be encoded")
                })?)?;
                Ok::<_, Error>((snapshot, next_history))
            }
            .await;
            let slow = started.elapsed() >= SAMPLE_INTERVAL;
            match result {
                Ok((snapshot, next_history)) => {
                    let mut failed = None;
                    let mut observed_bindings = HashSet::new();
                    let binding_count = group.inputs.len();
                    for (index, input) in group.inputs.into_iter().enumerate() {
                        let final_binding = (input.terminal || final_flush) && input.native_closed;
                        let key = input.key.clone();
                        let checkpoint = index + 1 == binding_count && failed.is_none();
                        if let Err(error) = self
                            .commit_git_pages(&snapshot, input, final_binding, slow, checkpoint)
                            .await
                        {
                            let _ = self.git_source_status(&key, "error", false).await;
                            if failed.as_deref() != Some("secret_in_payload") {
                                failed = Some(error.code.as_str().to_owned());
                            }
                        } else if !final_binding {
                            observed_bindings.insert(key);
                        }
                    }
                    let cache_check = serde_json::to_value(&snapshot)
                        .map_err(|_| {
                            Error::new(ErrorCode::Internal, "Git snapshot could not be encoded")
                        })
                        .and_then(|value| self.check_git_value(value));
                    let cache_rejected = cache_check.is_err();
                    if let Err(error) = cache_check
                        && failed.as_deref() != Some("secret_in_payload")
                    {
                        failed = Some(error.code.as_str().to_owned());
                    }
                    let mut cache = target.cache.lock_recover();
                    cache.watched = healthy
                        && !slow
                        && failed.is_none()
                        && snapshot.complete
                        && snapshot.history_complete;
                    cache.observed_bindings = observed_bindings;
                    cache.history_cursor = next_history
                        .filter(|_| failed.is_none() && snapshot.complete && !cache_rejected);
                    cache.backoff = if slow || failed.is_some() {
                        cache.backoff.saturating_mul(2).min(GIT_MAX_BACKOFF)
                    } else {
                        SAMPLE_INTERVAL
                    };
                    cache.next_attempt = Instant::now() + cache.backoff;
                    if cache_rejected || failed.as_deref() == Some("secret_in_payload") {
                        cache.snapshot = None;
                    } else {
                        cache.snapshot = Some(snapshot);
                    }
                    cache.error = failed;
                }
                Err(error) => {
                    if error.code.as_str() == crate::git_monitor::GIT_LISTING_LIMIT
                        && target.cache.lock_recover().error.as_deref() != Some(error.code.as_str())
                        && let Some(input) = group.inputs.first()
                    {
                        let policy =
                            eliot_core::SecretPolicy::new(self.inner.secrets.lock_recover().iter());
                        crate::logging::record(
                            &policy,
                            error.code.as_str(),
                            &[("agent", &input.key.0), ("method", "agent.git")],
                            Some(&error),
                        );
                    }
                    for input in group.inputs {
                        if (input.terminal || final_flush) && input.native_closed {
                            let _ = self
                                .commit_unavailable_git(
                                    &workspace,
                                    group.base_oid.as_deref(),
                                    input,
                                )
                                .await;
                        } else {
                            let _ = self.git_source_status(&input.key, "error", false).await;
                        }
                    }
                    let mut cache = target.cache.lock_recover();
                    if error.code == ErrorCode::SecretInPayload {
                        cache.snapshot = None;
                    }
                    cache.error = Some(error.code.as_str().to_owned());
                    cache.backoff = cache.backoff.saturating_mul(2).min(GIT_MAX_BACKOFF);
                    cache.next_attempt = Instant::now() + cache.backoff;
                }
            }
        }
        // Final bindings remain registered through hint attribution and source
        // closure. Consult the current registry, not this sweep's input snapshot,
        // so a concurrent new binding keeps its shared cache slot.
        self.retire_git_workspaces();
    }

    async fn commit_git_pages(
        &self,
        snapshot: &GitSnapshot,
        mut input: GitBindingInput,
        final_binding: bool,
        slow_probe: bool,
        checkpoint: bool,
    ) -> Result<()> {
        loop {
            let (hints, metadata_gap) = verified_file_hints(&snapshot.workspace, &input);
            self.check_git_value(
                serde_json::to_value(&hints).map_err(|_| {
                    Error::new(ErrorCode::Internal, "Git hints could not be encoded")
                })?,
            )?;
            {
                let mut store = self.inner.store.lock().await;
                // Recheck at the persistence boundary against the current shared secret set.
                self.check_git_value(serde_json::to_value(snapshot).map_err(|_| {
                    Error::new(ErrorCode::Internal, "Git snapshot could not be encoded")
                })?)?;
                self.check_git_value(serde_json::to_value(&hints).map_err(|_| {
                    Error::new(ErrorCode::Internal, "Git hints could not be encoded")
                })?)?;
                if metadata_gap {
                    let change = store.record_source_gap(
                        SourceGap {
                            gap_id: format!(
                                "git-file-hints:{}:{}:{}",
                                input.key.0, input.key.1, input.page.through
                            ),
                            agent_id: input.key.0.clone(),
                            generation: input.key.1,
                            source: "git".to_owned(),
                            families: vec!["file".to_owned()],
                            reason: "native_file_change_metadata_incomplete".to_owned(),
                            from: Some(input.cursor.to_string()),
                            to: Some(input.page.through.to_string()),
                        },
                        now_ms(),
                    )?;
                    self.inner.bus.publish(&change.events);
                }
                let events = store.record_git_observation(
                    &input.key.0,
                    input.key.1,
                    snapshot,
                    &hints,
                    input.page.through,
                    now_ms(),
                    checkpoint && (!final_binding || input.page.through >= input.barrier),
                )?;
                self.inner.bus.publish(&events);
            }
            if !final_binding || input.page.through >= input.barrier {
                break;
            }
            if input.page.through <= input.cursor {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Git hint cursor did not advance",
                ));
            }
            input.cursor = input.page.through;
            let store = self.inner.store.lock().await;
            input.page =
                store.git_hint_page(&input.key.0, input.key.1, input.cursor, PAGE_LIMIT)?;
        }
        let slow = slow_probe || !snapshot.complete || !snapshot.history_complete;
        self.git_source_status(&input.key, if slow { "slow" } else { "ok" }, final_binding)
            .await?;
        if final_binding {
            self.inner.git_bindings.lock_recover().remove(&input.key);
        }
        Ok(())
    }

    async fn commit_unavailable_git(
        &self,
        workspace: &str,
        base_oid: Option<&str>,
        mut input: GitBindingInput,
    ) -> Result<()> {
        // This is an explicit unknown readback: no paths, clean proofs, or HEAD
        // update. The durable gap precedes acknowledging the unobservable hint interval.
        let snapshot = GitSnapshot {
            workspace: workspace.to_owned(),
            head: None,
            branch: None,
            dirty: Vec::new(),
            commits: Vec::new(),
            clean_paths: Vec::new(),
            observed_at: now_ms(),
            complete: false,
            history_complete: false,
            history_gap: true,
            base_oid: base_oid.map(ToOwned::to_owned),
            committed_paths: Vec::new(),
            base_complete: false,
            upstream: None,
            upstream_dependency: None,
            work: None,
        };
        loop {
            let mut store = self.inner.store.lock().await;
            self.check_git_value(serde_json::to_value(&snapshot).map_err(|_| {
                Error::new(ErrorCode::Internal, "Git observation could not be encoded")
            })?)?;
            let change = store.record_source_gap(
                SourceGap {
                    gap_id: format!(
                        "git-unavailable:{}:{}:{}",
                        input.key.0, input.key.1, input.page.through
                    ),
                    agent_id: input.key.0.clone(),
                    generation: input.key.1,
                    source: "git".to_owned(),
                    families: vec!["git".to_owned(), "file".to_owned()],
                    reason: "git_observation_unavailable".to_owned(),
                    from: Some(input.cursor.to_string()),
                    to: Some(input.page.through.to_string()),
                },
                now_ms(),
            )?;
            self.inner.bus.publish(&change.events);
            let events = store.record_git_observation(
                &input.key.0,
                input.key.1,
                &snapshot,
                &[],
                input.page.through,
                now_ms(),
                false,
            )?;
            self.inner.bus.publish(&events);
            if input.page.through >= input.barrier {
                let events = store.set_git_source_status(
                    &input.key.0,
                    input.key.1,
                    "error",
                    true,
                    now_ms(),
                )?;
                self.inner.bus.publish(&events);
                drop(store);
                self.inner.git_bindings.lock_recover().remove(&input.key);
                return Ok(());
            }
            if input.page.through <= input.cursor {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Git hint cursor did not advance",
                ));
            }
            input.cursor = input.page.through;
            input.page =
                store.git_hint_page(&input.key.0, input.key.1, input.cursor, PAGE_LIMIT)?;
        }
    }

    async fn git_source_status(&self, key: &Key, health: &str, closed: bool) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        let events = store.set_git_source_status(&key.0, key.1, health, closed, now_ms())?;
        self.inner.bus.publish(&events);
        Ok(())
    }

    async fn finish_git_unavailable(&self) {
        match self.git_inputs().await {
            Ok(groups) => {
                for (workspace, group) in groups {
                    for input in group.inputs {
                        if input.native_closed {
                            let _ = self
                                .commit_unavailable_git(
                                    &workspace,
                                    group.base_oid.as_deref(),
                                    input,
                                )
                                .await;
                        } else {
                            let _ = self.git_source_status(&input.key, "stale", false).await;
                        }
                    }
                }
            }
            Err(error) => self.mark_git_unavailable(error.code.as_str()),
        }
        self.retire_git_workspaces();
    }

    fn note_git_read_error(&self, code: &str) {
        let targets: Vec<_> = self
            .inner
            .git_workspaces
            .lock_recover()
            .values()
            .cloned()
            .collect();
        for target in targets {
            target.cache.lock_recover().error = Some(code.to_owned());
        }
    }

    fn target(&self, agent: &str, generation: i64) -> Option<Arc<Target>> {
        self.inner
            .targets
            .lock_recover()
            .get(&ProcessKey::Agent(agent.to_owned(), generation))
            .cloned()
    }

    async fn sample_all(&self) {
        let targets: Vec<_> = self
            .inner
            .targets
            .lock_recover()
            .values()
            .cloned()
            .collect();
        #[cfg(target_os = "linux")]
        self.sample_all_sweep(targets).await;
        #[cfg(not(target_os = "linux"))]
        for target in targets {
            let _ = self.sample_target(&target).await;
        }
    }

    /// Sample every captured target from one shared host enumeration. New
    /// targets attached mid-sweep wait for the next sweep. The scan is skipped
    /// when no captured leader is current; a failed scan is committed as
    /// unavailable to each captured target without rescanning per target.
    /// All captured sampling locks are held across the shared scan; each is
    /// released right after that target's own commit.
    /// Returns the host enumerations this sweep performed: 0 when skipped or
    /// failed, 1 when scanned. The count is scoped to the sweep's return
    /// value, never to a process-global counter.
    #[cfg(target_os = "linux")]
    async fn sample_all_sweep(&self, targets: Vec<Arc<Target>>) -> usize {
        self.sample_all_sweep_with(targets, enumerate_process_sweep)
            .await
    }

    /// Sweep with the host enumeration injected: production passes
    /// [`enumerate_process_sweep`], while tests inject a failing or refusing
    /// enumerator scoped to that sweep.
    #[cfg(target_os = "linux")]
    async fn sample_all_sweep_with<E>(&self, targets: Vec<Arc<Target>>, enumerate: E) -> usize
    where
        E: FnOnce() -> Result<LinuxProcessSweep> + Send + 'static,
    {
        if targets.is_empty() {
            return 0;
        }
        // Serialize with concurrent per-target samplers in capture order; a
        // concurrent sampler holds at most one target lock, so this cannot
        // deadlock.
        let mut guards = Vec::with_capacity(targets.len());
        for target in &targets {
            guards.push(target.sampling.lock().await);
        }
        // One timestamp for the whole sweep, taken before the shared scan.
        let sampled_at = now_ms();
        let observers: Vec<CustodyObserver> = targets
            .iter()
            .map(|target| target.observer.clone())
            .collect();
        let scan = tokio::task::spawn_blocking(move || {
            let leaders_before: Vec<bool> = observers
                .iter()
                .map(|observer| observer.group_is_current())
                .collect();
            if !leaders_before.iter().any(|current| *current) {
                return Ok((leaders_before, None));
            }
            enumerate().map(|sweep| (leaders_before, Some(sweep)))
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::ProcessObservation,
                "process sampling task failed",
            )
        })
        .and_then(|result| result);
        let (leaders_before, sweep) = match scan {
            Ok((leaders, sweep)) => (leaders, sweep),
            Err(error) => {
                // All locks were held across the shared scan above; release
                // each target right after its own failure commit so a
                // single-target sampler waits only for earlier commits.
                let mut guards = guards.into_iter();
                for target in &targets {
                    let guard = guards.next();
                    let _ = self
                        .commit_snapshot(target, Err(error.clone()), sampled_at)
                        .await;
                    drop(guard);
                }
                return 0;
            }
        };
        // Enumeration was skipped only when every captured leader is gone; the
        // empty sweep is then unused because no member is attributed.
        let enumerations = usize::from(sweep.is_some());
        let sweep = sweep.unwrap_or(LinuxProcessSweep {
            entries: Vec::new(),
            complete: false,
        });
        let sweep = Arc::new(sweep);
        let mut built = Vec::with_capacity(targets.len());
        for (target, leader_before) in targets.iter().zip(leaders_before) {
            let observer = target.observer.clone();
            let process_owner = target.owner.clone();
            let sweep = Arc::clone(&sweep);
            let result = tokio::task::spawn_blocking(move || {
                observer.snapshot_with_sweep(&process_owner, sampled_at, &sweep, leader_before)
            })
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::ProcessObservation,
                    "process sampling task failed",
                )
            })
            .and_then(|result| result);
            built.push((target, result));
        }
        // Release the shared sweep before touching the Store.
        drop(sweep);
        // All locks were held across the shared scan and snapshot builds
        // above; release each target right after its own commit.
        let mut guards = guards.into_iter();
        for (target, result) in built {
            let guard = guards.next();
            let _ = self.commit_snapshot(target, result, sampled_at).await;
            drop(guard);
        }
        enumerations
    }

    async fn sample_target(&self, target: &Arc<Target>) -> Result<()> {
        let _sampling = target.sampling.lock().await;
        let observer = target.observer.clone();
        let process_owner = target.owner.clone();
        let sampled_at = now_ms();
        let result =
            tokio::task::spawn_blocking(move || observer.snapshot(&process_owner, sampled_at))
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorCode::ProcessObservation,
                        "process sampling task failed",
                    )
                })
                .and_then(|result| result);
        self.commit_snapshot(target, result, sampled_at).await
    }

    async fn commit_snapshot(
        &self,
        target: &Arc<Target>,
        result: Result<ProcessSnapshot>,
        sampled_at: i64,
    ) -> Result<()> {
        if matches!(target.key, ProcessKey::Task(_)) {
            match result {
                Ok(snapshot) => {
                    return self
                        .observe_turn_progress(target, &snapshot, sampled_at)
                        .await;
                }
                Err(error) => {
                    target.turn_progress.lock_recover().observed = None;
                    return Err(error);
                }
            }
        }
        let mut snapshot = match result {
            Ok(snapshot) => snapshot,
            Err(error) => {
                target.turn_progress.lock_recover().observed = None;
                target.cache.lock_recover().error = Some(error.code.as_str().to_owned());
                let _ = self.set_source_status(target, "error", false).await;
                return Err(error);
            }
        };
        if let Some(context) = &target.workspace {
            for sample in &mut snapshot.samples {
                // The platform's verified root role is presentation, not authority.
                if sample.record.role == "plugin" {
                    sample.record.role = context.role.to_owned();
                }
            }
        }
        let final_exit = snapshot.complete
            && snapshot
                .samples
                .iter()
                .all(|sample| sample.record.state == ProcessState::Exited);
        if matches!(target.key, ProcessKey::Agent(..)) {
            self.observe_turn_progress(target, &snapshot, sampled_at)
                .await?;
        }
        let observed = {
            let mut store = self.inner.store.lock().await;
            let mut result = Ok(());
            for samples in snapshot.samples.chunks(PAGE_LIMIT) {
                let events = if target.workspace.is_some() {
                    store.observe_workspace_processes(
                        &target.agent,
                        target.generation,
                        &ProcessSnapshot {
                            samples: samples.to_vec(),
                            complete: snapshot.complete,
                        },
                        sampled_at,
                    )
                } else {
                    let records: Vec<ProcessRecord> =
                        samples.iter().map(|sample| sample.record.clone()).collect();
                    store.observe_processes(&target.agent, target.generation, &records, sampled_at)
                };
                match events {
                    Ok(events) => self.inner.bus.publish(&events),
                    Err(error) => {
                        result = Err(error);
                        break;
                    }
                }
            }
            result
        };
        if let Err(error) = observed {
            target.cache.lock_recover().error = Some(error.code.as_str().to_owned());
            let _ = self.set_source_status(target, "error", false).await;
            return Err(error);
        }
        let health = if target.workspace.is_some() && !snapshot.complete {
            "slow"
        } else {
            "ok"
        };
        // Workspace source lifetime includes subsequent setup steps/removal;
        // set_source_status keeps it open even after this owned scope exits.
        if let Err(error) = self.set_source_status(target, health, final_exit).await {
            target.cache.lock_recover().error = Some(error.code.as_str().to_owned());
            return Err(error);
        }
        self.observe_sampled(target, &snapshot.samples, sampled_at)
            .await;
        *target.cache.lock_recover() = Cache {
            snapshot: Some(snapshot),
            sampled_at: Some(sampled_at),
            error: None,
        };
        if final_exit {
            let key = target.key.clone();
            let mut targets = self.inner.targets.lock_recover();
            if targets
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, target))
            {
                targets.remove(&key);
            }
        }
        Ok(())
    }

    async fn observe_turn_progress(
        &self,
        target: &Target,
        snapshot: &ProcessSnapshot,
        sampled_at: i64,
    ) -> Result<()> {
        use eliot_core::limits::NATIVE_PROGRESS_WINDOW;

        let Some(root) = snapshot
            .samples
            .iter()
            .find(|sample| sample.record.role == "plugin")
        else {
            target.turn_progress.lock_recover().observed = None;
            return Ok(());
        };
        let activity = target.observer.activity_snapshot();
        let mut store = self.inner.store.lock().await;
        let turn = match &target.key {
            ProcessKey::Agent(agent, generation) => store.agent_turn_progress(agent, *generation),
            ProcessKey::Task(runtime) => store.task_turn_progress(runtime),
            ProcessKey::Workspace(_) => return Ok(()),
        };
        let mut progress = target.turn_progress.lock_recover();
        let turn = match turn {
            Ok(Some(turn)) => turn,
            outcome => {
                progress.observed = None;
                return outcome.map(|_| ());
            }
        };
        let pulse_seq = progress
            .pulse
            .as_ref()
            .filter(|(id, scope)| *id == turn.turn_id && scope.as_ref() == turn.task_scope())
            .map_or(0, |_| progress.pulse_seq);
        let observed = progress
            .observed
            .get_or_insert_with(|| new_turn_observation(&turn));
        if observed.0 != turn.turn_id || observed.1.as_ref() != turn.task_scope() {
            *observed = new_turn_observation(&turn);
        }
        let native_seq = u64::try_from(turn.native_seq)
            .unwrap_or_default()
            .saturating_add(pulse_seq);
        let observed_at = std::time::Instant::now();
        if observed
            .2
            .observe(observed_at, native_seq, activity, NATIVE_PROGRESS_WINDOW)
            != StallObservation::Stalled
        {
            // Exit handling is owned by the existing source drain and Runtime lifecycle.
            return Ok(());
        }
        let (Some(cpu_time_ns), Some(read_bytes), Some(written_bytes)) = (
            activity.cpu_time_ns,
            activity.read_bytes,
            activity.written_bytes,
        ) else {
            return Ok(());
        };
        let evidence = TurnStallEvidence {
            process: root.record.identity.clone(),
            quiet_ms: observed.2.observed_quiet_duration(observed_at).as_millis() as u64,
            cpu_time_ns,
            read_bytes,
            written_bytes,
        };
        let events = match &target.key {
            ProcessKey::Agent(agent, generation) => {
                store.record_agent_turn_stall(agent, *generation, turn, evidence, sampled_at)?
            }
            ProcessKey::Task(runtime) => {
                store.record_task_turn_stall(runtime, &turn, evidence, sampled_at)?
            }
            ProcessKey::Workspace(_) => unreachable!("workspace observation has no native turn"),
        };
        self.inner.bus.publish(&events);
        Ok(())
    }

    /// Close heavy child-process episodes for the sampled Agent.
    /// Workspace targets are out of scope: their
    /// setup runner owns its own lifecycle. Failures here never fail the
    /// sample; the next sweep retries.
    async fn observe_sampled(&self, target: &Arc<Target>, samples: &[ProcessSample], now: i64) {
        if target.workspace.is_some() {
            return;
        }
        let thresholds = *self.inner.heavy_thresholds.lock_recover();
        let mut seen = HashSet::new();
        let mut probes = Vec::new();
        {
            let mut tracker = target.observe.lock_recover();
            for sample in samples {
                if sample.record.role != "child" {
                    continue;
                }
                let key = episode_key(&sample.record.identity);
                seen.insert(key.clone());
                if let Some(open) = tracker.episodes.get_mut(&key) {
                    apply_sample(open, sample, now);
                } else if !tracker.emitted_heavy.contains(&key)
                    && !probes.iter().any(|(known, _)| known == &key)
                {
                    probes.push((key, sample.record.identity.pid));
                }
            }
        }
        // Classify new identities outside the lock: one quick read-only
        // query per new child; failures fail closed (no episode opened).
        let mut classified = Vec::new();
        for (key, pid) in probes {
            if let Some(class) = command_class_for(pid) {
                classified.push((key, class));
            }
        }
        let mut closing = Vec::new();
        {
            let mut tracker = target.observe.lock_recover();
            for (key, class) in classified {
                tracker
                    .episodes
                    .entry(key)
                    .or_insert_with(|| OpenHeavyEpisode {
                        category: class.category,
                        category_source: class.source.to_owned(),
                        start_ms: now,
                        last_ms: now,
                        first_cpu_ns: None,
                        last_cpu_ns: None,
                        peak_rss_bytes: 0,
                        exit_code: None,
                        exited: false,
                        misses: 0,
                    });
            }
            // New episodes missed the first update pass; apply this sweep.
            for sample in samples {
                if sample.record.role != "child" {
                    continue;
                }
                let key = episode_key(&sample.record.identity);
                if let Some(open) = tracker.episodes.get_mut(&key)
                    && open.start_ms == now
                {
                    apply_sample(open, sample, now);
                }
            }
            tracker.episodes.retain(|key, open| {
                if seen.contains(key) {
                    return true;
                }
                open.misses = open.misses.saturating_add(1);
                if open.exited || open.misses >= 2 {
                    closing.push((key.clone(), std::mem::take(open)));
                    return false;
                }
                true
            });
        }
        // Hold back closing episodes whose category still has an open episode:
        // that command is still running, and this tail belongs to its single
        // episode. Held episodes rejoin the open map with their state intact.
        let mut ready: Vec<(String, OpenHeavyEpisode)> = Vec::new();
        {
            let mut tracker = target.observe.lock_recover();
            let open_categories: HashSet<String> = tracker
                .episodes
                .values()
                .map(|open| open.category.clone())
                .collect();
            for (key, open) in closing {
                if open_categories.contains(open.category.as_str()) {
                    tracker.episodes.insert(key, open);
                } else {
                    ready.push((key, open));
                }
            }
        }
        let mut episodes = Vec::with_capacity(ready.len());
        for (key, open) in ready {
            let end_source = if open.exited {
                "observed_exit"
            } else {
                "last_seen"
            };
            let episode = eliot_core::HeavyEpisode {
                category: open.category,
                category_source: open.category_source,
                started_at: open.start_ms,
                ended_at: open.last_ms.max(open.start_ms),
                end_source: end_source.to_owned(),
                duration_ms: open.last_ms.max(open.start_ms) - open.start_ms,
                cpu_ms: open
                    .first_cpu_ns
                    .and_then(|first| {
                        open.last_cpu_ns
                            .map(|last| last.saturating_sub(first) / 1_000_000)
                    })
                    .unwrap_or(0) as i64,
                peak_rss_bytes: open.peak_rss_bytes,
                exit_code: open.exit_code,
            };
            if episode.validate().is_ok() {
                target.observe.lock_recover().emitted_heavy.insert(key);
                episodes.push(episode);
            }
        }
        // Overlapping episodes from one command (wrapper, driver, compiler,
        // console host) merge into one episode per command.
        let mut heavy = Vec::new();
        for episode in eliot_core::merge_heavy_episodes(episodes) {
            if episode.crosses(&thresholds) {
                heavy.push(episode);
            }
        }
        if heavy.is_empty() {
            return;
        }
        let mut published = Vec::new();
        {
            let mut store = self.inner.store.lock().await;
            for episode in heavy {
                if let Ok(event) = store.commit_observe_event(
                    Some(&target.agent),
                    Some(target.generation),
                    eliot_core::ACTIVITY_HEAVY_KIND,
                    episode.payload(),
                    now,
                ) {
                    published.push(event);
                }
            }
        }
        if !published.is_empty() {
            self.inner.bus.publish(&published);
        }
    }

    async fn set_source_status(&self, target: &Target, health: &str, closed: bool) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        let events = if target.workspace.is_some() {
            store.set_workspace_process_source_status(
                &target.agent,
                target.generation,
                health,
                false,
                now_ms(),
            )?
        } else {
            store.set_process_source_status(
                &target.agent,
                target.generation,
                health,
                closed,
                now_ms(),
            )?
        };
        self.inner.bus.publish(&events);
        Ok(())
    }
}

impl TurnProgress {
    fn note(&mut self, turn: &str, scope: Option<CommandScope>) {
        if self
            .observed
            .as_ref()
            .is_some_and(|(id, observed_scope, _)| id != turn || *observed_scope != scope)
        {
            return;
        }
        self.pulse_seq = self.pulse_seq.saturating_add(1);
        self.pulse = Some((turn.to_owned(), scope));
    }
}

fn new_turn_observation(
    turn: &eliot_store::NativeTurnProgress,
) -> (String, Option<CommandScope>, StallDetector) {
    (
        turn.turn_id.clone(),
        turn.task_scope().cloned(),
        StallDetector::new(SAMPLE_INTERVAL * 3),
    )
}

fn verified_file_hints(workspace: &str, input: &GitBindingInput) -> (Vec<FileChangeHint>, bool) {
    let mut hints = Vec::new();
    let mut seen = HashSet::new();
    let mut gap = false;
    for event in &input.page.events {
        if event.agent.as_deref() != Some(input.key.0.as_str())
            || event.generation != Some(input.key.1)
            || event.source != "stream"
            || event.native_id.as_deref().is_none_or(str::is_empty)
            || event.kind != "tool.completed"
            || event.data.get("tool").and_then(Value::as_str) != Some("fileChange")
            || event.data.get("status").and_then(Value::as_str) != Some("completed")
        {
            continue;
        }
        gap |= event
            .data
            .get("changed_paths_truncated")
            .and_then(Value::as_bool)
            == Some(true);
        if event.data.get("redacted").and_then(Value::as_bool) == Some(true) {
            gap = true;
            continue;
        }
        let Some(paths) = event.data.get("changed_paths").and_then(Value::as_array) else {
            gap = true;
            continue;
        };
        let Some(event_seq) = u64::try_from(event.seq).ok().filter(|seq| *seq > 0) else {
            gap = true;
            continue;
        };
        for raw in paths {
            let Some(path) = raw
                .as_str()
                .and_then(|raw| normalize_hint(workspace, raw).ok())
            else {
                gap = true;
                continue;
            };
            if !seen.insert((path.to_owned(), event_seq)) {
                continue;
            }
            if hints.len() == PAGE_LIMIT {
                gap = true;
                continue;
            }
            hints.push(FileChangeHint {
                path: path.to_owned(),
                event_seq,
                ts: event.ts,
            });
        }
    }
    (hints, gap)
}

/// Only committed owners of native lifecycle families determine live-source health.
/// Retained gap boundaries and predecessors without those families are independent.
fn native_sources_healthy(states: Vec<Value>) -> Option<bool> {
    let mut selected = false;
    let mut unknown = false;
    let mut unhealthy = false;
    for state in states {
        let state: SourceState = serde_json::from_value(state).ok()?;
        if matches!(
            state.source.as_str(),
            "daemon" | "os" | "git" | "workspace_process"
        ) || !state.families.iter().any(|family| {
            matches!(
                family.as_str(),
                "session" | "turn" | "message" | "tool" | "request" | "child" | "goal" | "usage"
            )
        }) {
            continue;
        }
        selected = true;
        match (state.state.as_str(), state.health.as_str()) {
            ("open", "ok") => {}
            ("closed", _) | ("open", "slow" | "stale" | "error") => unhealthy = true,
            _ => unknown = true,
        }
    }
    if unhealthy {
        Some(false)
    } else if selected && !unknown {
        Some(true)
    } else {
        None
    }
}

fn age_ms(now: i64, timestamp: i64) -> Option<i64> {
    now.checked_sub(timestamp).filter(|age| *age >= 0)
}

fn stats_view(cache: &Cache, unavailable: Option<String>, now: i64) -> ProcessStatsView {
    let sample_age_ms = cache.sampled_at.and_then(|at| age_ms(now, at));
    let clock_regressed = cache.sampled_at.is_some_and(|at| at > now);
    let stale = unavailable.is_some()
        || cache.error.is_some()
        || clock_regressed
        || sample_age_ms.is_some_and(|age| age > SAMPLE_TTL_MS);
    let available = cache.snapshot.is_some() && !stale;
    let coverage = match cache.snapshot.as_ref() {
        None => StatsCoverage::Unknown,
        Some(_) if stale => StatsCoverage::Stale,
        Some(snapshot) if snapshot.complete => StatsCoverage::Complete,
        Some(_) => StatsCoverage::Partial,
    };
    let samples = cache
        .snapshot
        .as_ref()
        .filter(|_| available)
        .map(|snapshot| &snapshot.samples);
    let total_samples = samples.filter(|_| cache.snapshot.as_ref().is_some_and(|s| s.complete));
    let cpu_time_ns = total_samples.and_then(|samples| {
        if samples.is_empty() {
            return None;
        }
        samples.iter().try_fold(0_u64, |total, sample| {
            total.checked_add(sample.cpu_time_ns?)
        })
    });
    let rss_bytes = total_samples.and_then(|samples| {
        if samples.is_empty() {
            return None;
        }
        samples
            .iter()
            .try_fold(0_u64, |total, sample| total.checked_add(sample.rss_bytes?))
    });
    ProcessStatsView {
        available,
        sampled_at: cache.sampled_at,
        age_ms: sample_age_ms,
        ttl_ms: SAMPLE_TTL_MS,
        clock_regressed,
        coverage,
        complete: cache.snapshot.as_ref().map(|snapshot| snapshot.complete),
        cpu_time_ns,
        rss_bytes,
        samples: samples.cloned(),
        error: unavailable.or_else(|| cache.error.clone()),
    }
}

pub(crate) fn workspace_owner(agent: &str, target_generation: i64) -> String {
    format!("workspace:{agent}#{target_generation}")
}

fn episode_key(identity: &ProcessIdentity) -> String {
    let (boot, pid, start_time) = identity.key();
    format!("{boot}/{pid}/{start_time}")
}

fn apply_sample(open: &mut OpenHeavyEpisode, sample: &ProcessSample, now: i64) {
    open.last_ms = now;
    open.misses = 0;
    if let Some(cpu) = sample.cpu_time_ns {
        if open.first_cpu_ns.is_none() {
            open.first_cpu_ns = Some(cpu);
        }
        open.last_cpu_ns = Some(cpu);
    }
    if let Some(rss) = sample.rss_bytes {
        open.peak_rss_bytes = open.peak_rss_bytes.max(rss);
    }
    if sample.record.state == ProcessState::Exited {
        open.exited = true;
        open.exit_code = sample.record.exit_code;
    }
}

/// Read-only program identity for one owned child process: its own argv plus
/// ancestors' argv resolve through harness plumbing (console hosts, the
/// shell wrapper) to the program that actually consumed the resources. The
/// Windows probe uses `QueryFullProcessImageNameW` plus best-effort
/// `NtQueryInformationProcess` command-line and parent reads; Linux reads
/// `/proc/<pid>/cmdline` and `/proc/<pid>/stat`. Plumbing alone fails closed
/// to `None` so no episode opens on it.
#[cfg(windows)]
fn command_class_for(pid: u32) -> Option<crate::platform::CommandClass> {
    crate::platform::windows::resolve_heavy_category(pid)
}

#[cfg(target_os = "linux")]
fn command_class_for(pid: u32) -> Option<crate::platform::CommandClass> {
    crate::platform::unix::resolve_heavy_category(pid)
}

#[cfg(not(any(windows, target_os = "linux")))]
fn command_class_for(_pid: u32) -> Option<crate::platform::CommandClass> {
    None
}

fn owner(agent: &str, generation: i64) -> String {
    format!("agent:{agent}#{generation}")
}

/// A cache is installed only after Store accepts the exact observation.
/// Never let an older cache or a different process fact refresh a durable row.
fn refresh_process_timestamps(processes: &mut [ProcessRecord], cache: &Cache) {
    let Some(snapshot) = &cache.snapshot else {
        return;
    };
    let samples: HashMap<_, _> = snapshot
        .samples
        .iter()
        .map(|sample| (&sample.record.identity, &sample.record))
        .collect();
    for process in processes {
        let Some(sample) = samples.get(&process.identity) else {
            continue;
        };
        if sample.updated_at > process.updated_at
            && sample.owner == process.owner
            && sample.role == process.role
            && sample.state == process.state
            && sample.exit_code == process.exit_code
        {
            process.updated_at = sample.updated_at;
        }
    }
}

/// How much earlier a recorded process start can read than the true spawn:
/// one Windows system-time tick, or Linux's whole-second `btime`.
#[cfg(windows)]
const PROCESS_START_ROUNDING_MS: i64 = 16;
#[cfg(not(windows))]
const PROCESS_START_ROUNDING_MS: i64 = 1_000;
/// Extra lower margin for a call without native tool times: its `tool.started`
/// time is the daemon commit, which can trail the spawn under Store load.
const TOOL_COMMIT_LAG_MS: i64 = 1_000;
/// How long after its start a call with no recorded end can still spawn.
const OPEN_CALL_SPAWN_MS: i64 = 1_000;
/// Windows custody is the Agent's Job, so every member descends from the
/// session even after its launcher exits. A Linux process group proves less.
const CUSTODY_PROVES_DESCENT: bool = cfg!(windows);

fn harness_descendant_chain(
    pid: u32,
    start_time: u64,
    nodes: &HashMap<u32, crate::platform::ProcessNodeInfo>,
    sample_starts: &HashMap<u32, u64>,
    harness_pids: &HashMap<u32, u64>,
    plugin_pids: &HashMap<u32, u64>,
) -> Option<Vec<u32>> {
    let after_harness =
        CUSTODY_PROVES_DESCENT && harness_pids.values().any(|&h_start| h_start <= start_time);
    let mut chain = Vec::new();
    let mut seen = HashSet::from([pid]);
    let mut current_pid = pid;
    let mut current_start = start_time;
    for _ in 0..16 {
        let Some(node) = nodes.get(&current_pid) else {
            return after_harness.then_some(chain);
        };
        let Some(parent_pid) = node.parent_pid else {
            return after_harness.then_some(chain);
        };
        if parent_pid == 0 || !seen.insert(parent_pid) {
            return None;
        }
        if plugin_pids
            .get(&parent_pid)
            .is_some_and(|st| *st <= current_start)
        {
            return None;
        }
        let Some(&parent_start) = sample_starts
            .get(&parent_pid)
            .filter(|start| **start <= current_start)
        else {
            return after_harness.then_some(chain);
        };
        if !nodes
            .get(&parent_pid)
            .is_some_and(|parent| parent.process_group == node.process_group)
        {
            return after_harness.then_some(chain);
        }
        if harness_pids.contains_key(&parent_pid) {
            return Some(chain);
        }
        chain.push(parent_pid);
        current_pid = parent_pid;
        current_start = parent_start;
    }
    None
}

fn matches_declared_command(
    node: &crate::platform::ProcessNodeInfo,
    declared_commands: &[String],
) -> bool {
    if declared_commands.is_empty() {
        return false;
    }
    let candidate = node
        .command_line
        .clone()
        .unwrap_or_else(|| node.argv.join(" "));
    let candidate_trimmed = candidate.trim();
    if candidate_trimmed.is_empty() {
        return false;
    }
    declared_commands.iter().any(|declared| {
        let declared = declared.trim();
        !declared.is_empty() && candidate_trimmed.contains(declared)
    })
}

fn process_matches_tool_launch(node: &crate::platform::ProcessNodeInfo, mut command: &str) -> bool {
    let payload = node.command_line.as_deref().and_then(shell_command_payload);
    let payload_argv = payload
        .filter(|body| tool_command_head(body) == *body)
        .map(eliot_core::split_windows_command_line);
    for _ in 0..8 {
        if payload == Some(command.trim())
            || matches_direct_invocation(command, &node.argv)
            || payload_argv
                .as_deref()
                .is_some_and(|argv| matches_direct_invocation(command, argv))
        {
            return true;
        }
        let Some(inner) = shell_command_payload(tool_command_head(command)) else {
            break;
        };
        command = inner;
    }
    false
}

fn process_program(path: &str) -> &str {
    let name = path.rsplit(['/', '\\']).next().unwrap_or(path);
    if cfg!(windows)
        && let Some((stem, extension)) = name.rsplit_once('.')
        && ["exe", "cmd", "bat"]
            .iter()
            .any(|kind| extension.eq_ignore_ascii_case(kind))
    {
        return stem;
    }
    name
}

/// The inline script is the full command-line remainder after the shell flag.
/// In particular, `cmd /c cargo build` does not quote the script as one argument.
fn shell_command_payload(command: &str) -> Option<&str> {
    let command = command.trim();
    let (program, mut rest) = match command.chars().next()? {
        quote @ ('\'' | '"') => command[1..].split_once(quote)?,
        _ => command.split_once(char::is_whitespace)?,
    };
    let program = process_program(program).to_ascii_lowercase();
    if !eliot_core::SHELL_WRAPPER_PROGRAMS.contains(&program.as_str())
        && !matches!(program.as_str(), "sh" | "bash" | "dash" | "zsh")
    {
        return None;
    }
    while let Some((flag, remaining)) = rest.trim_start().split_once(char::is_whitespace) {
        rest = remaining.trim_start();
        match flag.to_ascii_lowercase().as_str() {
            "-c" | "-lc" | "-command" | "/c" => {
                let quote = rest.chars().next()?;
                if matches!(quote, '\'' | '"')
                    && let Some(body) = rest
                        .strip_prefix(quote)
                        .and_then(|body| body.strip_suffix(quote))
                    && (!body.contains(quote)
                        || (program == "cmd" && quote == '"' && body.starts_with('"')))
                {
                    return Some(body.trim());
                }
                return Some(rest.trim_end());
            }
            "-executionpolicy" | "-windowstyle" => {
                rest = rest.split_once(char::is_whitespace)?.1;
            }
            flag if flag.starts_with('-') || (program == "cmd" && flag.starts_with('/')) => {}
            _ => break,
        }
    }
    None
}

/// Recognize a literal leading invocation with optional shell redirection or
/// backgrounding. A program mentioned in a tool argument is not launch evidence.
fn matches_direct_invocation(command: &str, argv: &[String]) -> bool {
    let Some((program, args)) = argv.split_first() else {
        return false;
    };
    let parsed = eliot_core::split_windows_command_line(tool_command_head(command));
    let Some((invocation, words)) = parsed.split_first() else {
        return false;
    };
    let invoked_program = process_program(invocation.trim_matches('\''));
    let observed_program = process_program(program);
    let same_program = if cfg!(windows) {
        invoked_program.eq_ignore_ascii_case(observed_program)
    } else {
        invoked_program == observed_program
    };
    same_program
        && words.len() == args.len()
        && args
            .iter()
            .zip(words)
            .all(|(arg, word)| arg == word.trim_matches('\''))
}

fn tool_command_head(command: &str) -> &str {
    let command = command
        .trim_start()
        .trim_start_matches(['(', '&'])
        .trim_start();
    let mut quote = None;
    for (offset, ch) in command.char_indices() {
        match quote {
            Some(delimiter) if ch == delimiter => quote = None,
            Some(_) => {}
            None if matches!(ch, '\'' | '"') => quote = Some(ch),
            None if matches!(ch, '<' | '>' | '&' | ';' | '|' | ')' | '\n') => {
                let invocation = &command[..offset];
                if matches!(ch, '<' | '>')
                    && let Some((before_fd, fd)) = invocation.rsplit_once(char::is_whitespace)
                    && fd.len() == 1
                    && fd.as_bytes()[0].is_ascii_digit()
                {
                    return before_fd;
                }
                return invocation;
            }
            None => {}
        }
    }
    command
}

/// The tool call binding of a process start.
struct ToolBinding {
    /// The item id when exactly one call contains the start.
    item_id: Option<String>,
    /// The start of the newest containing call.
    started_at: i64,
    /// Every containing call used the harness's own times.
    native_times: bool,
}

/// The lower bound allows for start-time rounding, plus commit lag when a call
/// has no native tool times. The upper bound is the call's end. A call
/// with no recorded end covers only its own spawn, because the turn's end is
/// when a harness starts its helpers.
fn containing_tool_windows(
    proc_start_ms: i64,
    tool_windows: &[eliot_store::BackgroundWakeToolWindow],
) -> Vec<&eliot_store::BackgroundWakeToolWindow> {
    tool_windows
        .iter()
        .filter(|window| tool_window_contains(proc_start_ms, window))
        .collect()
}

fn tool_window_contains(start: i64, window: &eliot_store::BackgroundWakeToolWindow) -> bool {
    let margin = if window.native_clock {
        PROCESS_START_ROUNDING_MS
    } else {
        PROCESS_START_ROUNDING_MS + TOOL_COMMIT_LAG_MS
    };
    let end = window
        .completed_at
        .unwrap_or_else(|| window.started_at.saturating_add(OPEN_CALL_SPAWN_MS));
    start >= window.started_at.saturating_sub(margin) && start <= end
}

/// A binding uses the calls that provided launch evidence.
fn tool_binding(launching: &[&eliot_store::BackgroundWakeToolWindow]) -> Option<ToolBinding> {
    if launching.iter().any(|window| window.harness_waiting) {
        return None;
    }
    match launching {
        [] => None,
        [window] => Some(ToolBinding {
            item_id: Some(window.item_id.clone()),
            started_at: window.started_at,
            native_times: window.native_clock,
        }),
        several => Some(ToolBinding {
            item_id: None,
            started_at: several.iter().map(|window| window.started_at).max()?,
            native_times: several.iter().all(|window| window.native_clock),
        }),
    }
}

fn format_process_command_line(
    node: &crate::platform::ProcessNodeInfo,
    pid: u32,
    secrets: &eliot_core::SecretPolicy,
) -> (String, bool) {
    let raw = node
        .command_line
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
        .or_else(|| (!node.argv.is_empty()).then(|| node.argv.join(" ")))
        .or_else(|| {
            node.image_path
                .as_deref()
                .map(|path| path.rsplit(['/', '\\']).next().unwrap_or(path).to_owned())
        })
        .unwrap_or_else(|| format!("pid {pid}"));
    let sanitized: String = raw
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    let redacted = eliot_core::redact_secret_shapes(&secrets.redact_text(sanitized.trim()));
    if redacted.is_empty() {
        return (format!("pid {pid}"), false);
    }
    let limit = eliot_core::MAX_BACKGROUND_WAKE_COMMAND_BYTES;
    if redacted.len() <= limit {
        return (redacted, false);
    }
    let end = redacted.floor_char_boundary(limit);
    (redacted[..end].to_owned(), true)
}

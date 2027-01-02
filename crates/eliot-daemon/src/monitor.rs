//! OS facts and ephemeral counters, independent of the native lifecycle source.
use crate::{
    bus::Bus,
    common::{OrJsonError, PAGE_MAX, now_ms},
    fs_invalidation::WorkspaceInvalidation,
    git_monitor::GitProbe,
    platform::CustodyObserver,
    redaction::SecretSet,
    workspace_git::{DiffCheckout, ProjectReadbackReporter, watch_checkout},
};
use eliot_core::ErrorCode;
use eliot_core::{
    Agent, AgentEdit, AgentState, Error, GitSnapshot, ProcessIdentity, ProcessRecord,
    ProcessSample, ProcessSnapshot, ProcessState, Result, SessionUsage, WorkspacePhase,
    WorkspacePreparation,
    api::{
        FilesystemInvalidationState, FilesystemInvalidationView, GitObservation, GitView,
        LivenessBasis, LivenessView, MonitoringSourceState, ObservationData, ObservationView,
        ProcessStatsView, SourceState, StatsCoverage, WaitLineCounts, WorkspaceObservation,
        WorkspaceView,
    },
};
use eliot_plugin::sync::LockExt;
use eliot_store::Store;
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval, sleep_until},
};

const GIT_INTERVAL: Duration = Duration::from_secs(2);
const PAGE_LIMIT: usize = 1_000;
const WATCH_RETRY: Duration = Duration::from_secs(30);

type Key = (String, i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub(crate) struct GitBaseNoticeConfig {
    pub(crate) enabled: bool,
    pub(crate) wake: bool,
}

impl Default for GitBaseNoticeConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            wake: true,
        }
    }
}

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
    processes: Vec<ProcessRecord>,
    source: Option<SourceState>,
}

struct GitFacts {
    workspace: String,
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
    Workspace(WorkspaceProcessContext),
}

#[derive(Clone)]
pub(crate) struct WorkspaceProcessHandle {
    target: Arc<Target>,
    record: ProcessRecord,
}

#[derive(Clone)]
pub(crate) struct Monitoring {
    inner: Arc<State>,
}

mod patch_reads;
mod wakes;

struct State {
    wakes: wakes::WakeHints,
    store: crate::store_lock::StoreHandle,
    bus: Bus,
    secrets: SecretSet,
    targets: Mutex<HashMap<ProcessKey, Arc<Target>>>,
    git_bindings: Mutex<HashMap<Key, String>>,
    git_workspaces: Mutex<HashMap<String, Arc<GitWorkspace>>>,
    git_unavailable: Mutex<Option<String>>,
    project_readbacks: crate::workspace_git::ProjectReadCache,
    patch_reads: patch_reads::PatchReadCache,
    git_base_notices: Mutex<GitBaseNoticeConfig>,
}

struct Target {
    key: ProcessKey,
    agent: String,
    generation: i64,
    owner: String,
    observer: CustodyObserver,
    workspace: Option<WorkspaceProcessContext>,
    usage: Mutex<Option<SessionUsage>>,
    pinned_wake: Mutex<Option<(ProcessIdentity, crate::platform::PinnedProcess)>>,
    // Streaming text and runtime.progress may not have a durable event yet.
    turn_progress: Mutex<Option<(String, i64)>>,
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

#[derive(Default)]
struct GitWorkspace {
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

#[derive(Clone, Default)]
struct GitCache {
    snapshot: Option<GitSnapshot>,
    error: Option<String>,
    observed_bindings: HashSet<Key>,
}

#[derive(Default)]
struct GitGroup {
    base: Option<eliot_store::GitBase>,
    observe_upstream: bool,
    busy: bool,
    bindings: Vec<Key>,
    closing: HashSet<Key>,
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

    pub(crate) fn new(store: crate::store_lock::StoreHandle, bus: Bus, secrets: SecretSet) -> Self {
        Self {
            inner: Arc::new(State {
                wakes: wakes::WakeHints::default(),
                store,
                bus,
                secrets,
                targets: Mutex::new(HashMap::new()),
                git_bindings: Mutex::new(HashMap::new()),
                git_workspaces: Mutex::new(HashMap::new()),
                git_unavailable: Mutex::new(None),
                project_readbacks: Default::default(),
                patch_reads: Default::default(),
                git_base_notices: Mutex::new(GitBaseNoticeConfig::default()),
            }),
        }
    }

    pub(crate) fn set_git_base_notice_config(&self, config: GitBaseNoticeConfig) {
        *self.inner.git_base_notices.lock_recover() = config;
    }

    pub(crate) fn git_base_notice_config(&self) -> GitBaseNoticeConfig {
        *self.inner.git_base_notices.lock_recover()
    }

    fn mark_git_available(&self) {
        *self.inner.git_unavailable.lock_recover() = None;
    }

    /// Keep the latest accepted native session snapshot in the live monitor.
    /// Store remains the readback authority; this cache avoids waiting for a
    /// journal event to refresh usage readback.
    pub(crate) fn record_session_usage(&self, agent: &str, generation: i64, usage: SessionUsage) {
        let Some(target) = self.target(agent, generation) else {
            return;
        };
        let mut tracker = target.usage.lock_recover();
        let newer =
            tracker
                .as_ref()
                .is_none_or(|current| match (current.observed_at, usage.observed_at) {
                    (Some(current), Some(incoming)) => incoming > current,
                    (Some(_), None) => false,
                    (None, Some(_)) | (None, None) => true,
                });
        if newer {
            *tracker = Some(usage);
        }
    }

    pub(crate) fn live_session_usage(&self, agent: &str, generation: i64) -> Option<SessionUsage> {
        self.target(agent, generation)?.usage.lock_recover().clone()
    }

    pub(crate) async fn prepare_generation(&self, agent: &Agent) -> Result<()> {
        // Router admission already binds the canonical workspace, including on resume.
        let workspace = agent.workspace.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "Git observation requires an admitted workspace",
            )
        })?;
        let mut store = self.inner.store.admission().await;
        let events =
            store.write(|s, now| s.ensure_process_source(&agent.id, agent.generation, now))?;
        self.inner.bus.publish(&events);
        let events = store
            .write(|s, now| s.ensure_git_source(&agent.id, agent.generation, workspace, now))?;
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
        let mut store = self.inner.store.admission().await;
        let events = store
            .write(|s, now| s.ensure_git_source(&agent.id, agent.generation, workspace, now))?;
        self.inner.bus.publish(&events);
        if store
            .read()?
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

    pub(crate) fn attach(&self, agent: &Agent, observer: CustodyObserver) -> Result<()> {
        let key = ProcessKey::Agent(agent.id.clone(), agent.generation);
        let target = Arc::new(Target {
            key: key.clone(),
            agent: agent.id.clone(),
            generation: agent.generation,
            owner: owner(&agent.id, agent.generation),
            observer,
            workspace: None,
            usage: Mutex::default(),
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
            targets.insert(key, target);
        }
        Ok(())
    }

    pub(crate) fn note_agent_turn_progress(&self, agent: &str, generation: i64, turn: &str) {
        if let Some(target) = self.target(agent, generation) {
            *target.turn_progress.lock_recover() = Some((turn.to_owned(), now_ms()));
        }
    }

    /// Bind the frozen target before its mutator spawns, without creating an Agent
    /// generation/token or installing a native lifecycle source.
    pub(crate) async fn prepare_workspace_process(
        &self,
        context: &WorkspaceProcessContext,
    ) -> Result<()> {
        let events = self.inner.store.write(|s, now| {
            s.ensure_workspace_process_source(&context.agent, context.target_generation, now)
        })?;
        self.inner.bus.publish(&events);
        Ok(())
    }

    pub(crate) async fn workspace_process_unavailable(
        &self,
        context: &WorkspaceProcessContext,
    ) -> Result<()> {
        let events = self.inner.store.write(|s, now| {
            s.set_workspace_process_source_status(
                &context.agent,
                context.target_generation,
                "error",
                false,
                now,
            )
        })?;
        self.inner.bus.publish(&events);
        Ok(())
    }

    pub(crate) fn attach_workspace_process(
        &self,
        context: WorkspaceProcessContext,
        (observer, identity): (CustodyObserver, ProcessIdentity),
    ) -> Result<WorkspaceProcessHandle> {
        let key = ProcessKey::Workspace(context.clone());
        let target = Arc::new(Target {
            key: key.clone(),
            agent: context.agent.clone(),
            generation: context.target_generation,
            owner: workspace_owner(&context.agent, context.target_generation),
            observer,
            workspace: Some(context.clone()),
            usage: Mutex::default(),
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
        let record = ProcessRecord {
            identity,
            owner: target.owner.clone(),
            role: context.role.to_owned(),
            state: ProcessState::Running,
            exit_code: None,
            updated_at: now_ms(),
        };
        let handle = WorkspaceProcessHandle { target, record };
        self.record_workspace_root(&handle)?;
        Ok(handle)
    }

    pub(crate) fn finish_workspace_process(
        &self,
        mut handle: WorkspaceProcessHandle,
        quiescent: bool,
        code: Option<i32>,
    ) -> Result<()> {
        self.inner.targets.lock_recover().remove(&handle.target.key);
        if quiescent {
            handle.record.state = ProcessState::Exited;
            handle.record.exit_code = code;
        } else {
            handle.record.state = ProcessState::Unknown;
        }
        self.record_workspace_root(&handle)
    }

    fn record_workspace_root(&self, handle: &WorkspaceProcessHandle) -> Result<()> {
        let target = &handle.target;
        let events = self.inner.store.write(|s, now| {
            s.observe_workspace_processes(
                &target.agent,
                target.generation,
                std::slice::from_ref(&handle.record),
                now,
            )
        })?;
        self.inner.bus.publish(&events);
        Ok(())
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
            let mut store = self.inner.store.admission().await;
            let current = store.read()?.get_agent(agent)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "process.put Agent was not found")
            })?;
            if current.generation != generation
                || current.is_terminal()
                || store.read()?.get_agent_token(agent, generation)?.is_none()
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "process.put generation is no longer controlled",
                ));
            }
            let events = store.write(|s, now| {
                s.observe_processes(agent, generation, std::slice::from_ref(&sample.record), now)
            })?;
            self.inner.bus.publish(&events);
        }
        serde_json::to_value(sample.record).or_json_error(
            ErrorCode::Internal,
            "process acknowledgement could not be encoded",
        )
    }

    /// Called after the actor has waited for the leader and its Job/group.
    pub(crate) async fn finish_generation(&self, agent: &Agent, code: Option<i32>) -> Result<()> {
        // The root is recorded before observer attachment, even on setup failure.
        let mut store = self.inner.store.admission().await;
        let events = store
            .write(|s, now| s.finish_agent_processes(&agent.id, agent.generation, code, now))?;
        self.inner.bus.publish(&events);
        let events = store.write(|s, now| {
            s.set_process_source_status(&agent.id, agent.generation, "ok", true, now)
        })?;
        self.inner.bus.publish(&events);
        self.inner
            .targets
            .lock_recover()
            .remove(&ProcessKey::Agent(agent.id.clone(), agent.generation));
        Ok(())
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
        let records = self
            .inner
            .store
            .read(|s| s.list_processes(&target.owner, None, PAGE_LIMIT))?;
        let snapshot = tokio::task::spawn_blocking(move || target.snapshot(&records))
            .await
            .map_err(|_| Error::new(ErrorCode::ProcessObservation, "process query failed"))??;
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

    pub(crate) fn view(&self, store: &Store, agent: &Agent) -> ObservationView {
        Self::read_observation_facts(store, agent)
            .map(|facts| self.render_observation(&facts))
            .unwrap_or_else(|error| ObservationView::unavailable(error.code.as_str().to_owned()))
    }

    pub(crate) fn read_observation_facts(store: &Store, agent: &Agent) -> Result<ObservationFacts> {
        let processes =
            store.list_processes(&owner(&agent.id, agent.generation), None, PAGE_LIMIT)?;
        let last_model_progress = store.last_model_progress(&agent.id, agent.generation)?;
        let sources = store.list_source_states(&agent.id, agent.generation);
        let workspace = Self::read_workspace_facts(store, agent, sources.as_deref().ok());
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
            source_healthy: sources
                .and_then(decode_source_states)
                .ok()
                .as_deref()
                .and_then(native_sources_healthy),
            workspace,
            git,
            cacheable,
        })
    }

    pub(crate) fn render_observation(&self, facts: &ObservationFacts) -> ObservationView {
        let (processes, stats) =
            self.read_stats(&facts.id, facts.generation, false, &facts.processes);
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
            stats,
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
    fn read_workspace_facts(
        store: &Store,
        agent: &Agent,
        agent_sources: Option<&[Value]>,
    ) -> Result<Option<WorkspaceFacts>> {
        let Some(preparation) = store.get_workspace(&agent.id)? else {
            return Ok(None);
        };
        let generation = preparation.target_generation;
        let processes =
            store.list_processes(&workspace_owner(&agent.id, generation), None, PAGE_LIMIT)?;
        let workspace_sources;
        let states = match agent_sources {
            Some(states) if generation == agent.generation => states,
            _ => {
                workspace_sources = store.list_source_states(&agent.id, generation)?;
                &workspace_sources
            }
        };
        let source = states
            .iter()
            .find(|state| state.get("source").and_then(Value::as_str) == Some("workspace_process"))
            .map(SourceState::deserialize)
            .transpose()
            .or_json_error(
                ErrorCode::Internal,
                "invalid workspace source-state projection",
            )?;
        Ok(Some(WorkspaceFacts {
            generation,
            phase: preparation.phase,
            processes,
            source,
        }))
    }

    fn render_workspace(&self, agent: &str, facts: &WorkspaceFacts) -> WorkspaceView {
        let (processes, stats) = self.read_stats(agent, facts.generation, true, &facts.processes);
        WorkspaceView::Data(Box::new(WorkspaceObservation {
            owner: workspace_owner(agent, facts.generation),
            target_generation: facts.generation,
            phase: facts.phase,
            processes_truncated: processes.len() == PAGE_LIMIT,
            processes,
            stats,
            source: facts.source.clone(),
        }))
    }

    // Render on the blocking RPC reader. Cached fleet facts never contain OS counters.
    fn read_stats(
        &self,
        agent: &str,
        generation: i64,
        workspace: bool,
        records: &[ProcessRecord],
    ) -> (Vec<ProcessRecord>, ProcessStatsView) {
        let stats = stats_view(self.snapshot(agent, generation, workspace, records));
        let processes = match &stats.samples {
            Some(samples) => samples.iter().map(|s| s.record.clone()).collect(),
            None => records.to_vec(),
        };
        (processes, stats)
    }

    pub(crate) fn snapshot(
        &self,
        agent: &str,
        generation: i64,
        workspace: bool,
        records: &[ProcessRecord],
    ) -> Result<Option<ProcessSnapshot>> {
        if !workspace {
            return match self.target(agent, generation) {
                Some(target) => target.snapshot(records).map(Some),
                None => Ok(None),
            };
        }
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
            return Ok(None);
        }
        let mut snapshot = ProcessSnapshot {
            samples: Vec::new(),
            complete: true,
        };
        for target in targets {
            let current = target.snapshot(records)?;
            snapshot.complete &= current.complete;
            snapshot.samples.extend(current.samples);
        }
        if snapshot.samples.len() > PAGE_LIMIT {
            snapshot.samples.truncate(PAGE_LIMIT);
            snapshot.complete = false;
        }
        Ok(Some(snapshot))
    }

    pub(crate) async fn git_view(&self, agent: &Agent) -> Result<GitView> {
        let store = self.inner.store.readers().snapshot()?;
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
        let invalidation = target
            .as_ref()
            .map_or_else(FilesystemInvalidationView::inactive, |target| {
                target.watch.lock_recover().view()
            });
        let unavailable = self.inner.git_unavailable.lock_recover().clone();
        let snapshot = cache.snapshot.as_ref();
        let sampled_at = snapshot.map(|snapshot| snapshot.observed_at);
        let now = now_ms();
        let age = sampled_at.and_then(|at| age_ms(now, at));
        let clock_regressed = sampled_at.is_some_and(|at| at > now);
        let stale = unavailable.is_some() || cache.error.is_some() || clock_regressed;
        let value = GitView::Data(Box::new(GitObservation {
            available: snapshot.is_some() && !stale,
            workspace: workspace.to_owned(),
            observed_at: sampled_at,
            age_ms: age,
            clock_regressed,
            filesystem_invalidation: invalidation,
            head: snapshot.and_then(|snapshot| snapshot.head.clone()),
            branch: snapshot.and_then(|snapshot| snapshot.branch.clone()),
            dirty: snapshot.map(|snapshot| snapshot.dirty.clone()),
            commits: snapshot.map(|snapshot| snapshot.commits.clone()),
            complete: snapshot.map(|snapshot| snapshot.complete),
            base_oid: snapshot.and_then(|snapshot| snapshot.base_oid.clone()),
            committed_paths: snapshot.map(|snapshot| snapshot.committed_paths.clone()),
            base_complete: snapshot.map(|snapshot| snapshot.base_complete),
            line_counts: snapshot.and_then(|snapshot| {
                let work = &snapshot.work;
                if !work.available {
                    return None;
                }
                Some(WaitLineCounts {
                    files_changed: work.files_changed?,
                    insertions: work.insertions?,
                    deletions: work.deletions?,
                })
            }),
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

    pub(crate) async fn finish_git(&self) {
        self.inner.project_readbacks.clear();
        if let Ok(groups) = self.git_inputs(true) {
            for group in groups.into_values() {
                for key in group.bindings {
                    self.finish_binding(&key, "stale", group.closing.contains(&key));
                }
            }
            self.retire_git_workspaces();
        }
        self.release_git_watchers();
    }

    pub(crate) fn mark_git_unavailable(&self, code: &str) {
        self.inner.project_readbacks.clear();
        *self.inner.git_unavailable.lock_recover() = Some(code.to_owned());
        self.release_git_watchers();
    }

    pub(crate) fn project_git_fallbacks(&self) -> usize {
        self.inner.project_readbacks.live_fallbacks()
    }

    pub(crate) async fn project_readbacks(
        &self,
        registrations: &mut [eliot_core::api::ProjectRegistrationView],
        single: bool,
        include_git_state: bool,
        report: ProjectReadbackReporter<'_>,
    ) {
        let unavailable = self.inner.git_unavailable.lock_recover().is_some();
        self.inner
            .project_readbacks
            .apply(
                registrations,
                single,
                include_git_state,
                unavailable,
                report,
            )
            .await;
    }

    pub(crate) async fn run_git(
        self,
        shutdown: watch::Receiver<bool>,
        running: impl FnOnce(),
        report: ProjectReadbackReporter<'_>,
    ) -> Result<()> {
        tokio::try_join!(
            self.clone().run_workspace_git(shutdown.clone(), running),
            self.run_project_readbacks(shutdown, report),
        )?;
        Ok(())
    }

    async fn run_project_readbacks(
        &self,
        mut shutdown: watch::Receiver<bool>,
        report: ProjectReadbackReporter<'_>,
    ) -> Result<()> {
        let mut ticks = interval(GIT_INTERVAL);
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
            next = Instant::now() + GIT_INTERVAL;
            let refresh = async {
                let registrations = self.inner.store.read(|snapshot| {
                    snapshot.list_project_registrations("owner", None, PAGE_MAX)
                })?;
                crate::workspace_git::WorkspaceGit::refresh_project_readbacks(
                    cache,
                    &registrations,
                    report,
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
        running: impl FnOnce(),
    ) -> Result<()> {
        let mut ticks = interval(GIT_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // A bound Agent's native stream closing makes its binding final:
        // read it now instead of at the next tick, so a stopped Agent's Git
        // source closes (and `agent.delete` stops answering busy) promptly.
        let mut committed = Some(self.inner.bus.subscribe());
        self.mark_git_available();
        running();
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                _ = ticks.tick() => self.sample_git(false, None).await,
                event = async { committed.as_mut().expect("guarded receiver").recv().await },
                    if committed.is_some() =>
                {
                    match event {
                        Ok(event) if event.kind == "turn.completed"
                            || (event.kind == "source.closed" && event.data["source"] == "stream") => {
                            if let Some(key) = event.agent.clone().zip(event.generation) {
                                self.sample_git(false, Some(&key)).await;
                            }
                        }
                        Ok(_) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            self.sample_git(true, None).await;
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
        self.sample_git(true, None).await;
        Ok(())
    }

    fn git_inputs(&self, flush: bool) -> Result<HashMap<String, GitGroup>> {
        let observe_upstream = self.git_base_notice_config().enabled;
        let bindings = self.inner.git_bindings.lock_recover().clone();
        let store = self.inner.store.readers().snapshot()?;
        let mut groups: HashMap<String, GitGroup> = HashMap::new();
        for (key, workspace) in bindings {
            let Some(current) = store.get_agent(&key.0)? else {
                self.inner.git_bindings.lock_recover().remove(&key);
                continue;
            };
            let historical = key.1 < current.generation;
            let group = groups.entry(workspace.clone()).or_default();
            if group.bindings.is_empty() {
                group.base = store.git_base(&workspace)?;
            }
            if historical
                || ((current.is_terminal() || flush)
                    && store.read_source_state(&key.0, key.1, "stream")?["state"] == "closed")
            {
                group.closing.insert(key.clone());
            }
            group.busy |= current.state == AgentState::Busy;
            group.observe_upstream |=
                observe_upstream && !historical && current.receives_git_base_notices();
            group.bindings.push(key);
        }
        Ok(groups)
    }

    fn release_git_watchers(&self) {
        let targets: Vec<_> = self
            .inner
            .git_workspaces
            .lock_recover()
            .values()
            .cloned()
            .collect();
        for target in targets {
            let retired = std::mem::take(&mut *target.watch.lock_recover());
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
        &self,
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
                    let watcher = watch_checkout(&workspace, common_dir.as_deref());
                    let _ = sender.send(watcher);
                })
                .is_err()
            {
                target.watch.lock_recover().pending = None;
            }
        }
        (dirty, healthy)
    }

    async fn sample_git(&self, flush: bool, ended: Option<&Key>) {
        let groups = match self.git_inputs(flush) {
            Ok(groups) => groups,
            Err(error) => {
                self.note_git_read_error(error.code.as_str());
                return;
            }
        };
        for (workspace, group) in groups {
            let target = self.inner.git_workspaces.lock_recover()[&workspace].clone();
            let live = group.closing.len() < group.bindings.len();
            let (dirty, healthy) = self.update_watcher(
                &target,
                &workspace,
                group.base.as_ref().map(|b| b.common_dir.as_str()),
                live,
            );
            if !flush
                && !dirty
                && group.closing.is_empty()
                && (healthy || !group.busy)
                && !ended.is_some_and(|key| group.bindings.contains(key))
                && group
                    .bindings
                    .iter()
                    .all(|key| target.cache.lock_recover().observed_bindings.contains(key))
            {
                continue;
            }
            let started = Instant::now();
            let result = async {
                let previous = self
                    .inner
                    .store
                    .read(|s| s.previous_git_head(&workspace, &group.bindings))?;
                let mut snapshot = GitProbe::new()?
                    .probe(
                        &workspace,
                        group.base.as_ref().map(|b| b.oid.as_str()),
                        group.base.as_ref().and_then(|b| b.task_main.as_deref()),
                        previous,
                        now_ms(),
                    )
                    .await?;
                if group.observe_upstream
                    && !flush
                    && let Some(branch) = snapshot.branch.as_deref()
                    && branch.len() <= 256
                    && eliot_core::api::valid_diff_path(branch)
                    && let Ok(checkout) = DiffCheckout::open(
                        &workspace,
                        group.base.as_ref().map(|b| b.common_dir.as_str()),
                    )
                    && checkout.head().ok().as_ref() == snapshot.head.as_ref()
                    && snapshot.head.is_some()
                    && let Ok(tip) = checkout.origin_default()
                    && tip.branch() != Some(branch)
                    && self.check_git_value(serde_json::json!(tip)).is_ok()
                {
                    snapshot.upstream_dependency = group
                        .base
                        .as_ref()
                        .and_then(|b| checkout.base_dependency(b.reference.as_deref()?, &b.oid))
                        .filter(|dependency| {
                            self.check_git_value(serde_json::json!(dependency)).is_ok()
                        });
                    snapshot.upstream = Some(tip);
                }
                self.check_git_value(serde_json::to_value(&snapshot).map_err(|_| {
                    Error::new(ErrorCode::Internal, "Git snapshot could not be encoded")
                })?)?;
                let events = self
                    .inner
                    .store
                    .write(|s, _| s.record_git_observation(&group.bindings, &snapshot))?;
                self.inner.bus.publish(&events);
                Ok::<_, Error>(snapshot)
            }
            .await;
            let health = match &result {
                Err(_) => "error",
                Ok(snapshot) if !snapshot.complete || started.elapsed() >= GIT_INTERVAL => "slow",
                Ok(_) => "ok",
            };
            let mut observed = HashSet::new();
            for key in group.bindings {
                let closed = group.closing.contains(&key);
                if self.finish_binding(&key, health, closed) && !closed {
                    observed.insert(key);
                }
            }
            let mut cache = target.cache.lock_recover();
            cache.observed_bindings = observed;
            match result {
                Ok(snapshot) => {
                    cache.snapshot = Some(snapshot);
                    cache.error = None;
                }
                Err(error) => {
                    cache.snapshot = None;
                    cache.error = Some(error.code.as_str().to_owned());
                }
            }
        }
        self.retire_git_workspaces();
    }

    fn finish_binding(&self, key: &Key, health: &str, closed: bool) -> bool {
        let Ok(events) = self
            .inner
            .store
            .write(|s, now| s.set_git_source_status(&key.0, key.1, health, closed, now))
        else {
            return false;
        };
        self.inner.bus.publish(&events);
        if closed {
            self.inner.git_bindings.lock_recover().remove(key);
        }
        true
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

    pub(crate) fn last_turn_pulse(&self, agent: &Agent) -> Option<i64> {
        let target = self.target(&agent.id, agent.generation)?;
        let pulse = target.turn_progress.lock_recover();
        let (turn, at) = pulse.as_ref()?;
        (agent.active_turn.as_ref() == Some(turn)).then_some(*at)
    }
}

impl Target {
    fn snapshot(&self, records: &[ProcessRecord]) -> Result<ProcessSnapshot> {
        let mut snapshot = self.observer.snapshot(&self.owner, now_ms())?;
        // The Job/group knows membership, not which member the plugin registered.
        // Bind the saved role by birth identity, also after daemon adoption.
        for sample in &mut snapshot.samples {
            if let Some(context) = &self.workspace {
                if sample.record.role == "plugin" {
                    sample.record.role = context.role.to_owned();
                }
            } else if records
                .iter()
                .any(|r| r.role == "harness" && r.identity == sample.record.identity)
            {
                sample.record.role = "harness".to_owned();
            }
        }
        Ok(snapshot)
    }
}

pub(crate) fn decode_source_states(sources: Vec<Value>) -> Result<Vec<SourceState>> {
    sources
        .into_iter()
        .map(serde_json::from_value)
        .collect::<serde_json::Result<_>>()
        .or_json_error(
            ErrorCode::Internal,
            "Agent source state projection is invalid",
        )
}

/// Only committed owners of native lifecycle families determine live-source health.
/// Retained gap boundaries and predecessors without those families are independent.
pub(crate) fn native_sources_healthy(states: &[SourceState]) -> Option<bool> {
    let mut selected = false;
    let mut unknown = false;
    for state in states {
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
            ("closed", _) | ("open", "slow" | "stale" | "error") => return Some(false),
            _ => unknown = true,
        }
    }
    (selected && !unknown).then_some(true)
}

fn age_ms(now: i64, timestamp: i64) -> Option<i64> {
    now.checked_sub(timestamp).filter(|age| *age >= 0)
}

fn stats_view(result: Result<Option<ProcessSnapshot>>) -> ProcessStatsView {
    let (snapshot, error) = match result {
        Ok(snapshot) => (snapshot, None),
        Err(error) => (None, Some(error.code.as_str().to_owned())),
    };
    let sampled_at = snapshot
        .as_ref()
        .and_then(|s| s.samples.first())
        .map(|s| s.record.updated_at);
    let now = now_ms();
    let coverage = match &snapshot {
        None => StatsCoverage::Unknown,
        Some(snapshot) if snapshot.complete => StatsCoverage::Complete,
        Some(_) => StatsCoverage::Partial,
    };
    let total_samples = snapshot.as_ref().filter(|s| s.complete).map(|s| &s.samples);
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
        available: snapshot.is_some(),
        sampled_at,
        age_ms: sampled_at.and_then(|at| age_ms(now, at)),
        ttl_ms: 4_000,
        clock_regressed: sampled_at.is_some_and(|at| at > now),
        coverage,
        complete: snapshot.as_ref().map(|snapshot| snapshot.complete),
        cpu_time_ns,
        rss_bytes,
        samples: snapshot.map(|s| s.samples),
        error,
    }
}

pub(crate) fn workspace_owner(agent: &str, target_generation: i64) -> String {
    format!("workspace:{agent}#{target_generation}")
}

fn owner(agent: &str, generation: i64) -> String {
    format!("agent:{agent}#{generation}")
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

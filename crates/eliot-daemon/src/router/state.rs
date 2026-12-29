use super::plugin_host::{AgentCredentials, PluginHostOptions};
use super::*;
use crate::monitor::GitBaseNoticeConfig;
use eliot_core::api::WorkerTaskHealth;
use std::sync::atomic::AtomicU8;
use tokio::sync::RwLock;

pub(crate) struct RpcLogContext {
    pub(crate) principal: String,
    pub(crate) method: String,
}

#[derive(Clone)]
pub(crate) struct Router {
    pub(super) inner: Arc<RouterInner>,
}

/// Coalesced hints for the single Task controller. No admission state lives here.
#[derive(Default)]
pub(super) struct TaskPolicyChanges {
    pub(super) rebuild: bool,
    pub(super) disk_reclaimed: bool,
    pub(super) assignments: HashSet<String>,
}

pub(super) struct RouterInner {
    pub(super) rpc_latencies: crate::rpc_latency::RpcLatencies,
    pub(super) update_boot: Mutex<update_health::BootHealth>,
    acl_notices: Arc<crate::acl_notice::AclNotices>,
    pub(super) data_root: PathBuf,
    pub(super) stand_store_root: Option<PathBuf>,
    pub(super) store: StoreHandle,
    pub(super) autonomy_reader: Arc<tokio::sync::Semaphore>,
    pub(super) projection_readers: Arc<eliot_store::ProjectionReaders>,
    pub(super) fleet_observations: Mutex<Option<FleetObservationCache>>,
    pub(super) confirmed_stuck: Mutex<Arc<eliot_store::StuckStates>>,
    pub(super) integration_cleaned: tokio::sync::Notify,
    pub(super) publication_previews: Mutex<task_publication::Previews>,
    pub(super) publication_wake: tokio::sync::Notify,
    pub(super) checkpoint_configuration_changed: tokio::sync::Notify,
    pub(super) publication_deadline: watch::Sender<Option<i64>>,
    pub(super) bus: Bus,
    pub(super) mail: crate::config::MailConfig,
    pub(super) attention: crate::config::AttentionConfig,
    pub(super) attention_threshold_cache: Mutex<attention::ThresholdCache>,
    pub(super) background_wake_max_wait_ms: i64,
    /// Ordinary live-loss handoff starts at this daemon's startup time.
    pub(super) started_at_ms: i64,
    /// Task start operations whose sender is running in this daemon. A start
    /// absent from this set has no sender left: this daemon's sender ended or
    /// an earlier daemon, which held the data-directory lock, sent it.
    pub(super) task_start_senders: Mutex<HashSet<String>>,
    pub(super) owner_token: String,
    pub(super) cloud_mcp_credential: OnceLock<String>,
    pub(super) secrets: SecretSet,
    pub(super) agent_credentials: AgentCredentials,
    pub(super) assignment_observations: Mutex<folder_intake::assignment::Observations>,
    pub(super) catalog_cache: Mutex<catalog::CatalogCache>,
    pub(super) allowance_reads: Mutex<quota::AllowanceReads>,
    profile_cache: Mutex<crate::config::ProfileCache>,
    pub(super) catalog_refresh: tokio::sync::Notify,
    pub(super) catalog_updates: tokio::sync::watch::Sender<catalog::AggregateUpdate>,
    pub(super) owner_submissions: OwnerSubmissionQueue,
    pub(super) command_submits: CommandSubmissionQueue,
    pub(super) plugin_host: PluginHost,
    pub(super) monitoring: Monitoring,
    pub(super) workspaces: WorkspaceManager,
    pub(super) workspace_recovery_error: Mutex<Option<String>>,
    pub(super) plugin_crashes: Mutex<PluginCrashStatus>,
    pub(super) previous_crash: Mutex<Option<CrashMarker>>,
    pub(super) worker_tasks: Mutex<Vec<WorkerTaskStatus>>,
    /// Worker names already reported as unregistered. In-memory only, so a
    /// restart logs each missing registration once more.
    worker_registration_missing_logged: Mutex<HashSet<String>>,
    pub(super) automatic_cleanup: Mutex<cleanup::AutomaticCleanupState>,
    pub(super) cleanup_worker: Mutex<Option<String>>,
    pub(super) mode: Arc<AtomicU8>,
    pub(super) restart_lease: Arc<Mutex<Option<RestartLease>>>,
    pub(super) restart_writes: RwLock<()>,
    pub(super) shutdown_ready: AtomicBool,
    #[cfg(windows)]
    pub(super) windows: AsyncMutex<restart::Windows>,
    custody_wake: tokio::sync::Notify,
    pub(super) progress: watch::Sender<u64>,
    pub(super) operation_cancellation: watch::Sender<bool>,
    pub(super) inference_ops: AsyncMutex<()>,
    pub(super) inference_runner: AsyncMutex<()>,
    pub(super) inference_workers: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
    /// Memory inference calls whose native process family exit is unproven
    /// (`Unknown { quiescent: false }`). Cleanup and native dispatch stay
    /// fenced for these ids; the fence lifts only on daemon restart.
    pub(super) inference_unquiescent: Mutex<HashSet<String>>,
    /// Wake ordinary launch waiters on committed routing changes.
    pub(super) launch_wake: watch::Sender<u64>,
    task_policy: Mutex<TaskPolicyChanges>,
    task_policy_changed: tokio::sync::Notify,
}

pub(super) const STATUS_BLOCKER_MAX: usize = 64;

#[derive(Default)]
pub(super) struct PluginCrashStatus {
    pub(super) markers: Vec<CrashMarker>,
    pub(super) truncated: bool,
}

impl Router {
    pub(crate) fn projection_readers(&self) -> &Arc<eliot_store::ProjectionReaders> {
        &self.inner.projection_readers
    }

    /// Pin one committed snapshot for the projection and its authority checks.
    /// Mutations still recheck authority on the writer at admission.
    pub(super) async fn read_snapshot<T: Send + 'static>(
        &self,
        read: impl FnOnce(&eliot_store::Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        crate::common::read_snapshot(&self.inner.projection_readers, read).await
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
    ) -> Result<(Self, WorkspaceManager)> {
        let stand_store_root = crate::config::stand_store_root(&data_root)?;
        let secrets: SecretSet = Arc::new(Mutex::new(HashSet::from([owner_token.clone()])));
        let agent_credentials: AgentCredentials = Arc::new(Mutex::new(Default::default()));
        let (progress, _) = watch::channel(0_u64);
        let (operation_cancellation, _) = watch::channel(false);
        let (launch_wake, _) = watch::channel(0_u64);
        let projection_readers = Arc::clone(store.readers());
        let monitoring = Monitoring::new(
            Arc::clone(&store),
            Arc::clone(&projection_readers),
            bus.clone(),
            Arc::clone(&secrets),
        );
        let acl_notices = Arc::new(crate::acl_notice::AclNotices::default());
        let workspaces = WorkspaceManager::new(
            data_root.clone(),
            Arc::clone(&store),
            Arc::clone(&projection_readers),
            bus.clone(),
            Arc::clone(&secrets),
            progress.clone(),
            monitoring.clone(),
            Arc::clone(&acl_notices),
        );
        let plugin_host = PluginHost::new(
            PluginHostOptions::new(
                data_root.clone(),
                Arc::clone(&projection_readers),
                owner_token.clone(),
                stand_store_root.clone(),
                agent_mcp_url,
            ),
            Arc::clone(&store),
            bus.clone(),
            Arc::clone(&secrets),
            Arc::clone(&agent_credentials),
            progress.clone(),
            monitoring.clone(),
            Arc::clone(&acl_notices),
        );
        let catalog_cache = Mutex::new(catalog::CatalogCache::new(&data_root));
        let router = Self {
            inner: Arc::new(RouterInner {
                projection_readers,
                publication_previews: Mutex::default(),
                publication_wake: tokio::sync::Notify::new(),
                checkpoint_configuration_changed: tokio::sync::Notify::new(),
                publication_deadline: watch::channel(None).0,
                fleet_observations: Mutex::default(),
                rpc_latencies: Default::default(),
                update_boot: Default::default(),
                acl_notices,
                data_root,
                stand_store_root,
                store,
                autonomy_reader: Arc::new(tokio::sync::Semaphore::new(1)),
                confirmed_stuck: Mutex::new(Arc::default()),
                integration_cleaned: tokio::sync::Notify::new(),
                bus,
                mail,
                attention: config.attention,
                attention_threshold_cache: Mutex::default(),
                background_wake_max_wait_ms: config.background_wake_max_wait_secs * 1_000,
                started_at_ms: now_ms(),
                task_start_senders: Mutex::default(),
                owner_token,
                cloud_mcp_credential: OnceLock::new(),
                secrets,
                agent_credentials,
                assignment_observations: Mutex::default(),
                catalog_cache,
                allowance_reads: Mutex::new(quota::AllowanceReads::default()),
                profile_cache: Mutex::new(crate::config::ProfileCache::default()),
                catalog_refresh: tokio::sync::Notify::new(),
                catalog_updates: tokio::sync::watch::channel(None).0,
                owner_submissions: OwnerSubmissionQueue::default(),
                command_submits: CommandSubmissionQueue::default(),
                plugin_host,
                monitoring,
                workspaces: workspaces.clone(),
                workspace_recovery_error: Mutex::new(None),
                plugin_crashes: Mutex::new(PluginCrashStatus::default()),
                previous_crash: Mutex::new(None),
                worker_tasks: Mutex::new(
                    worker_status::WORKER_NAMES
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
                automatic_cleanup: Mutex::new(cleanup::AutomaticCleanupState::default()),
                cleanup_worker: Mutex::new(None),
                mode: Arc::new(AtomicU8::new(MODE_OPEN)),
                restart_lease: Arc::default(),
                restart_writes: RwLock::new(()),
                shutdown_ready: AtomicBool::new(false),
                #[cfg(windows)]
                windows: AsyncMutex::default(),
                custody_wake: tokio::sync::Notify::new(),
                progress,
                operation_cancellation,
                inference_ops: AsyncMutex::new(()),
                inference_runner: AsyncMutex::new(()),
                inference_workers: Mutex::new(HashMap::new()),
                inference_unquiescent: Mutex::new(HashSet::new()),
                launch_wake,
                task_policy: Mutex::default(),
                task_policy_changed: tokio::sync::Notify::new(),
            }),
        };
        Ok((router, workspaces))
    }

    pub(crate) fn custody_wake(&self) -> &tokio::sync::Notify {
        &self.inner.custody_wake
    }

    pub(crate) fn progress_receiver(&self) -> watch::Receiver<u64> {
        self.inner.progress.subscribe()
    }

    pub(crate) fn launch_wake_receiver(&self) -> watch::Receiver<u64> {
        self.inner.launch_wake.subscribe()
    }

    pub(super) async fn next_task_policy_change(&self) -> TaskPolicyChanges {
        self.inner.task_policy_changed.notified().await;
        std::mem::take(&mut *self.inner.task_policy.lock_recover())
    }

    pub(crate) fn signal_task_policy(&self) {
        self.inner.task_policy.lock_recover().rebuild = true;
        self.inner.task_policy_changed.notify_one();
    }

    pub(super) fn signal_disk_reclaimed(&self) {
        self.signal_launch_wake();
        self.inner.task_policy.lock_recover().disk_reclaimed = true;
        self.inner.task_policy_changed.notify_one();
    }

    pub(super) fn signal_task_assignment(&self, project: &str) {
        // A release or rebind can drop a worktree hold without a Bus event.
        self.cleanup_wake().notify_one();
        self.inner
            .task_policy
            .lock_recover()
            .assignments
            .insert(project.to_owned());
        self.inner.task_policy_changed.notify_one();
    }

    pub(crate) fn signal_launch_wake(&self) {
        self.inner.launch_wake.send_modify(|value| {
            *value = value.wrapping_add(1);
        });
    }

    pub(crate) fn attention_config(&self) -> crate::config::AttentionConfig {
        self.inner.attention
    }

    pub(crate) fn monitoring(&self) -> Monitoring {
        self.inner.monitoring.clone()
    }

    pub(crate) fn set_git_base_notice_config(&self, config: GitBaseNoticeConfig) {
        self.inner.monitoring.set_git_base_notice_config(config);
    }

    pub(crate) fn enable_cloud_mcp(
        &self,
        config: &crate::cloud_mcp::CloudMcpConfig,
    ) -> Result<String> {
        let credential = format!("{}{}", ulid::Ulid::generate(), ulid::Ulid::generate());
        self.inner
            .cloud_mcp_credential
            .set(credential.clone())
            .map_err(|_| {
                Error::new(
                    ErrorCode::CloudMcpAlreadyRunning,
                    "cloud MCP credential already active",
                )
            })?;
        self.inner.secrets.lock_recover().extend([
            credential.clone(),
            config.hostname.clone(),
            format!("https://{}.cloudflareaccess.com", config.access_team_name),
            config.access_audience_tag.clone(),
        ]);
        Ok(credential)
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
            // The on-demand variable worker supplies its own status row.
            if tasks.len() >= eliot_core::api::DaemonStatusResponse::MAX_AUTOMATION_TASKS - 1 {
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
        self.inner.bus.note_command_events(events);
        self.signal_progress();
    }

    pub(crate) fn operation_cancellation_receiver(&self) -> watch::Receiver<bool> {
        self.inner.operation_cancellation.subscribe()
    }

    pub(crate) async fn report_acl_repairs(
        &self,
        policy: &SecretPolicy,
        data_root: &std::path::Path,
        removed: Vec<crate::platform::ForeignDataDirAce>,
    ) -> bool {
        self.inner
            .acl_notices
            .report(
                &self.inner.store,
                &self.inner.bus,
                policy,
                data_root,
                removed,
            )
            .await
    }

    pub(super) fn signal_progress(&self) {
        self.inner.progress.send_modify(|value| {
            *value = value.wrapping_add(1);
        });
    }

    pub(crate) fn set_previous_crash(&self, crash: Option<CrashMarker>) {
        *self.inner.previous_crash.lock_recover() = crash;
    }

    pub(crate) fn secret_policy_snapshot(&self) -> Arc<SecretPolicy> {
        let secrets = self.inner.secrets.lock_recover();
        Arc::new(SecretPolicy::new(secrets.iter()))
    }

    pub(super) fn redact_native_value(&self, value: &mut Value) {
        crate::redaction::redact_registered_outcome(value, &self.inner.secrets);
    }

    pub(super) fn resolve_profile_cached(&self, name: &str) -> Result<Value> {
        crate::config::resolve_profile_cached(
            &self.inner.profile_cache,
            &self.inner.data_root,
            name,
        )
    }

    /// Resolve a named profile into a launch snapshot with its native store
    /// and build inputs captured. The single preparation shared by routed,
    /// named and child launches, so the same profile freezes the same fields
    /// on every path. Callers extract the harness with their own error.
    pub(super) fn resolved_launch_snapshot(&self, name: &str) -> Result<Value> {
        self.capture_launch_inputs(self.resolve_profile_cached(name)?)
    }

    pub(super) fn capture_launch_inputs(&self, mut snapshot: Value) -> Result<Value> {
        crate::config::capture_native_store_inputs(
            &mut snapshot,
            self.inner.stand_store_root.as_deref(),
        )?;
        crate::config::capture_build_inputs(&mut snapshot, |name| std::env::var_os(name))?;
        Ok(snapshot)
    }
}

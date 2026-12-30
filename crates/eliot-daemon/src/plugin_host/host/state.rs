use super::*;

pub(crate) type AgentCredentials = Arc<Mutex<HashMap<(String, i64), String>>>;

pub(crate) struct PluginHostOptions {
    data_root: PathBuf,
    projection_readers: Arc<eliot_store::ProjectionReaders>,
    owner_token: String,
    stand_store_root: Option<PathBuf>,
    agent_mcp_url: Option<String>,
}

impl PluginHostOptions {
    pub(crate) fn new(
        data_root: PathBuf,
        projection_readers: Arc<eliot_store::ProjectionReaders>,
        owner_token: String,
        stand_store_root: Option<PathBuf>,
        agent_mcp_url: Option<String>,
    ) -> Self {
        // Plugins read their `[harness.<name>]` settings from this file
        // themselves; the daemon only records where it lives.
        eliot_plugin::harness_settings::set_config_file(data_root.join("config.toml"));
        Self {
            data_root,
            projection_readers,
            owner_token,
            stand_store_root,
            agent_mcp_url,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct AgentKey {
    pub(super) id: String,
    pub(super) generation: i64,
}

impl AgentKey {
    pub(super) fn execution_scope(&self) -> ExecutionScope {
        ExecutionScope::AgentGeneration {
            agent_id: self.id.clone(),
            generation: self.generation,
        }
    }
}

pub(super) struct RuntimeEntry {
    pub(super) work: mpsc::Sender<RuntimeMessage>,
    pub(super) snapshot: Arc<Semaphore>,
    pub(super) control: mpsc::Sender<RuntimeControl>,
    pub(super) start_command_id: String,
    pub(super) verbs: HashSet<String>,
    pub(super) endpoint: PluginEndpoint,
}

#[derive(Clone)]
pub(super) struct PluginEndpoint {
    pub(super) client: PluginClient,
    pub(super) journal: eliot_plugin::peer::journal::Journal,
    pub(super) stderr: StderrView,
    pub(super) source_credentials: Arc<[String]>,
}

#[derive(Default)]
pub(super) struct RunningPlugins(pub(super) HashMap<ExecutionScope, RuntimeEntry>);

impl RunningPlugins {
    pub(super) fn get(&self, key: &AgentKey) -> Option<&RuntimeEntry> {
        self.0.get(&key.execution_scope())
    }

    pub(super) fn get_mut(&mut self, key: &AgentKey) -> Option<&mut RuntimeEntry> {
        self.0.get_mut(&key.execution_scope())
    }

    pub(super) fn contains_key(&self, key: &AgentKey) -> bool {
        self.0.contains_key(&key.execution_scope())
    }

    pub(super) fn agents(&self) -> impl Iterator<Item = (AgentKey, &RuntimeEntry)> {
        self.0.iter().filter_map(|(scope, entry)| {
            let ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } = scope
            else {
                return None;
            };
            Some((
                AgentKey {
                    id: agent_id.clone(),
                    generation: *generation,
                },
                entry,
            ))
        })
    }
}

pub(super) struct HostState {
    pub(super) acl_notices: Arc<crate::acl_notice::AclNotices>,
    pub(super) data_root: PathBuf,
    pub(super) stand_store_root: Option<PathBuf>,
    pub(super) agent_mcp_url: Option<String>,
    pub(super) owner_token: String,
    pub(super) store: StoreHandle,
    pub(super) projection_readers: Arc<eliot_store::ProjectionReaders>,
    pub(super) tool_batches: source_intake::ReadyToolBatches,
    pub(super) bus: Bus,
    pub(super) monitoring: Monitoring,
    pub(super) agent_custodies: AgentCustodies,
    pub(super) secrets: SecretSet,
    pub(super) agent_credentials: AgentCredentials,
    pub(super) progress: watch::Sender<u64>,
    pub(super) late_batch_causes: Mutex<HashMap<AgentKey, String>>,
    pub(super) planned_restart_cutoff: Mutex<Option<String>>,
    pub(super) running: Mutex<RunningPlugins>,
    pub(super) source_readers: Mutex<HashMap<AgentKey, SourceReader>>,
    pub(super) planned_stops: Mutex<HashMap<AgentKey, Arc<Mutex<Option<DeferredLoss>>>>>,
    pub(super) startup_gate: AsyncMutex<()>,
    pub(super) startup_closed: AtomicBool,
    pub(super) readers: Mutex<HashMap<String, native_queries::Reader>>,
    pub(super) discovery_closed: AtomicBool,
    pub(super) launch_reader_slots: Arc<Semaphore>,
}

pub(super) struct AgentActorConfig {
    pub(super) task_attempt: bool,
    pub(super) state: Weak<HostState>,
    pub(super) monitoring: Monitoring,
    pub(super) key: AgentKey,
    pub(super) agent: Agent,
    pub(super) start_command: Command,
    pub(super) journal: eliot_plugin::peer::journal::Journal,
    pub(super) owner_rules: Option<String>,
    pub(super) instance_dir: String,
    pub(super) store_root: PathBuf,
    pub(super) plugin_credential: String,
    pub(super) _prepared_mcp: Option<mcp_sources::PreparedConfig>,
    pub(super) target_environment: Value,
    pub(super) mcp_environment: Option<Value>,
    pub(super) pass_agent_identity_to_shell: bool,
    pub(super) deadlines: Option<eliot_core::RuntimeDeadlines>,
    pub(super) source_credentials: Arc<[String]>,
    pub(super) resume_from: Option<Value>,
    pub(super) source_state: Option<Value>,
    pub(super) stderr: StderrView,
}

pub(super) struct PendingFailure {
    pub(super) reply: Option<oneshot::Sender<Result<Value>>>,
    pub(super) error: Error,
    pub(super) command_id: String,
}

pub(super) struct PluginCommandCompletion {
    pub(super) command: Command,
    pub(super) reply: oneshot::Sender<Result<Value>>,
    pub(super) result: Result<Value>,
}

pub(super) type PendingCommandFuture =
    Pin<Box<dyn Future<Output = PluginCommandCompletion> + Send>>;

pub(super) struct EventSource {
    pub(super) store: StoreHandle,
    pub(super) bus: Bus,
    pub(super) monitoring: Monitoring,
    pub(super) source_credentials: Arc<[String]>,
    pub(super) state: Weak<HostState>,
    pub(super) key: AgentKey,
    pub(super) expected_credential: String,
    pub(super) command_guard_policy: CommandGuardPolicy,
    pub(super) journal: eliot_plugin::peer::journal::Journal,
}

#[derive(Clone)]
pub(crate) struct PluginHost {
    pub(super) state: Arc<HostState>,
}

impl PluginHost {
    #[allow(
        clippy::too_many_arguments,
        reason = "The operation's distinct inputs remain explicit at its established call boundary."
    )]
    pub(crate) fn new(
        options: PluginHostOptions,
        store: StoreHandle,
        bus: Bus,
        secrets: SecretSet,
        agent_credentials: AgentCredentials,
        progress: watch::Sender<u64>,
        monitoring: Monitoring,
        acl_notices: Arc<crate::acl_notice::AclNotices>,
    ) -> Self {
        let PluginHostOptions {
            data_root,
            projection_readers,
            owner_token,
            stand_store_root,
            agent_mcp_url,
        } = options;
        Self {
            state: Arc::new(HostState {
                acl_notices,
                data_root,
                projection_readers,
                stand_store_root,
                agent_mcp_url,
                owner_token,
                store,
                tool_batches: source_intake::ReadyToolBatches::default(),
                bus,
                monitoring,
                agent_custodies: AgentCustodies::default(),
                secrets,
                agent_credentials,
                progress,
                late_batch_causes: Mutex::new(HashMap::new()),
                planned_restart_cutoff: Mutex::new(None),
                running: Mutex::new(RunningPlugins::default()),
                source_readers: Mutex::new(HashMap::new()),
                planned_stops: Mutex::new(HashMap::new()),
                startup_gate: AsyncMutex::new(()),
                startup_closed: AtomicBool::new(false),
                readers: Mutex::new(HashMap::new()),
                discovery_closed: AtomicBool::new(false),
                launch_reader_slots: Arc::new(Semaphore::new(native_queries::MAX_LAUNCH_READERS)),
            }),
        }
    }
}

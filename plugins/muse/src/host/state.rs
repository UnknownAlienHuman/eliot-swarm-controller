use super::*;

#[derive(Default)]
pub(super) struct MusePlugin {
    pub(super) initialized: Option<Initialized>,
    pub(super) session: Option<AgentSession>,
    pub(super) failed_start: Option<FailedStart>,
    pub(super) binding: Option<Binding>,
    pub(super) daemon: Option<watch::Receiver<Option<PeerClient>>>,
    pub(super) deadlines: Option<watch::Sender<eliot_core::RuntimeDeadlines>>,
    pub(super) original_start: Option<[u8; 32]>,
    pub(super) start_response: Option<Value>,
    pub(super) task: Option<task::TaskSession>,
}

pub(super) struct Initialized {
    pub(super) protocol: eliot_plugin::protocol::PluginProtocolVersion,
    pub(super) credential: String,
    pub(super) instance_dir: String,
    pub(super) store_root: Option<String>,
}

pub(super) struct RuntimeSource {
    pub(super) journal: Journal,
    pub(super) daemon: watch::Receiver<Option<PeerClient>>,
}

/// One start already settled failed: the daemon retires this plugin
/// process and never re-sends agent.start.
pub(super) struct FailedStart;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionPhase {
    Ready,
    Unknown,
    Stopped,
}

pub(super) struct AgentSession {
    pub(super) agent_id: String,
    pub(super) generation: i64,
    pub(super) start_command_id: String,
    pub(super) phase: SessionPhase,
    pub(super) session_id: Option<String>,
    pub(super) native_scope: String,
    pub(super) selected_effort: Option<String>,
    /// Selector that the first and subsequent provider responses must match.
    pub(super) expected_model: Option<String>,
    /// The startup flag is fixed for this owned host's lifetime.
    pub(super) contributor_mode_forced: bool,
    pub(super) secrets: Vec<String>,
    pub(super) native: NativeProcess,
    pub(super) native_client: NativeClient,
    pub(super) events: EventHandle,
    pub(super) current_turn: Option<(String, String)>,
    pub(super) stop_command_id: Option<String>,
    /// Kept until the native host accepts a turn with the bundled skill pointer.
    pub(super) skill_pointer: Option<String>,
    /// Last Eliot configure operation whose native setter ACK and fresh idle
    /// model readback were both verified. A later snapshot may use only this
    /// exact operation id to recover a daemon-side lost reply.
    pub(super) configure_operation_id: Option<String>,
}

pub(super) struct InitializedNative {
    pub(super) effort: Option<String>,
    pub(super) scope: String,
    pub(super) fingerprint: String,
    pub(super) catalogue_omits_model: bool,
}

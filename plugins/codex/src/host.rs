mod agent_commands;
mod agent_runtime;
mod agent_start;
mod dispatch;
mod native_setup;
mod plan;
mod readback;
mod readers;
mod task_facts;
mod task_input;
mod task_start;

use crate::profile_config::ProfileFields;
use crate::{
    events::{self, EventConfig, EventHandle},
    mcp::policy_from_profile,
    native::{
        NativeClient, NativeFrame, NativeLaunch, NativeProcess,
        types::{
            NativeCollaborationMode, NativeCollaborationSettings, NativeModelEntry,
            NativeTurnStartParams, ThreadStartReadback,
        },
    },
    route::CodexRoute,
    task_hooks::{HookConfig, TaskHooks},
};
use eliot_core::ErrorCode;
use eliot_core::api::native_profile::{CollaborationMode, SandboxPermissions};
use eliot_core::api::{TaskTurnAction, TaskTurnCommand, TaskTurnControlState};
use eliot_core::{
    CommandScope, CyberAccessProgram, Error, InjectPoint, McpPolicy, NativeStoreBinding, Result,
    SecretPolicy, TaskAttemptInitialSendParams, TaskAttemptStartParams,
};
use eliot_plugin::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    DiscoverParams, InitializeParams, Peer, PeerClient, PluginManifest, RpcRequest,
    native_transport::NativeFrameReceiver,
    peer::journal::Binding,
    protocol::{
        AgentStartBlocker, ArchivedResumeBinding, NativeTurnEvidenceRequest, stream_sources,
    },
    retry::{Readiness, settle_readiness},
    session::{
        StartEffectiveReadback, StartRequestedPlan, attach_reply_diagnostics, begin_stop, decode,
        ensure_dedicated_reader, ensure_fresh_start, ensure_reader_harness, frozen_start_profile,
        frozen_start_workspace, initialize_fields_valid, is_passed_env, is_secret_name,
        native_no_write, not_initialized, paths_equal, register_native_process, rejected_control,
        request_reply_ids, start_effective_readback, start_ready_result, start_requested_plan,
        target_environment as shared_target_environment, unknown_control, unknown_snapshot,
        validate_binding, validate_identity, with_claimed_context,
    },
    skill,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

pub(crate) use dispatch::run_attached;
pub use dispatch::run_codex;
pub(crate) use plan::native_scope;
pub(crate) use readback::{find_owned_turn, find_task_detector_turn, read_owned_thread};

use crate::discovery::collect_model_pages as discover_models;
use agent_runtime::{AgentSession, SessionPhase, discard_failed_start, runtime_connection_closed};
use agent_start::PreparedThread;
use dispatch::{CodexPlugin, Initialized, RPC_TIMEOUT, wait_events};
use native_setup::{
    SelectedModel, profile_cyber_access_program, require_cyber_access_program,
    verify_catalogue_effort,
};
use plan::{
    ValidatedStartPlan, Worker, local_start_plan_profile_error, target_environment,
    validate_start_plan,
};
use readback::thread_state;
use task_facts::{TaskEventTurn, TaskFactSink, serve_task_facts};
use task_start::{TaskSession, validate_task_owner_scope};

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
    Error, InjectArgs, InjectPoint, McpPolicy, NativeStoreBinding, Result, SecretPolicy,
    TaskAttemptInitialSendParams, TaskAttemptStartParams, TaskNativeSession,
};
use eliot_plugin::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    DiscoverParams, InitializeParams, MAX_EVENT_BYTES, MAX_TEXT_BYTES, Peer, PeerClient,
    PluginManifest, RpcRequest,
    native_transport::NATIVE_QUEUE_OVERFLOW_AT_EOF,
    native_transport::NativeFrameReceiver,
    peer::journal::Binding,
    protocol::{
        AgentStartBlocker, ArchivedResumeBinding, NativeArchiveParams, NativeDeleteParams,
        NativeTurnEvidenceRequest, ProfileStoreParams, stream_sources,
    },
    resume::ResumePreflight,
    retry::{Readiness, Retry, RetryFact, RetryOperation, settle_readiness},
    session::{
        ModelSelection, StartEffectiveReadback, StartRequestedPlan, agent_resume_subject,
        attach_reply_diagnostics, begin_stop, decode, ensure_dedicated_reader, ensure_fresh_start,
        ensure_no_start_input, ensure_reader_harness, frozen_start_profile, frozen_start_workspace,
        initialize_fields_valid, is_passed_env, is_secret_name, native_no_write, not_initialized,
        paths_equal, register_native_process, rejected_control, request_reply_ids,
        start_effective_readback, start_ready_result, start_requested_plan,
        target_environment as shared_target_environment, unknown_control, unknown_snapshot,
        validate_binding, validate_identity, validate_source_plan, with_claimed_context,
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
    time::{Instant, timeout_at},
};

/// Shared error re-coding, kept under the local path for the sibling
/// modules that reach it through this host.
pub(crate) use eliot_plugin::session::contextual_error;

pub(crate) use dispatch::run_attached;
pub use dispatch::run_codex;
pub(crate) use native_setup::NETWORK_PERMISSION_REVOKED;
pub(crate) use plan::native_scope;
pub(crate) use readback::{find_owned_turn, find_task_detector_turn, read_owned_thread};

use agent_runtime::{
    AgentDeadlineGuard, AgentRestart, AgentSession, SessionPhase, discard_failed_start,
    drain_agent_runtime, retire_agent_runtime, runtime_connection_closed,
};
use agent_start::{PreparedThread, deliver_swarm_skill};
use dispatch::{CodexPlugin, FailedStart, Initialized, RPC_TIMEOUT, wait_task_events};
#[cfg(windows)]
use native_setup::verify_windows_sandbox_ready;
use native_setup::{
    CodexPrincipal, NativeStartContext, SelectedModel, account_unavailable_error,
    agent_resume_params, discover_models, pre_dispatch_read_error, profile_cyber_access_program,
    prove_current_principal, prove_replacement_principal, require_cyber_access_program,
    restart_deadline_error, sandbox_matches, unconfirmed_start_cleanup_error,
    verify_catalogue_effort, verify_sandbox, verify_thread_settings,
};
use plan::{
    TargetEnvironment, ValidatedStartPlan, frozen_store_binding, local_start_plan_profile_error,
    start_fields, target_environment, validate_start_plan,
};
use readback::{
    read_final_text, read_latest_native_turn_status, read_latest_turn_status, read_owned_turn,
    thread_state, verify_resume_preflight,
};
use task_facts::{TaskEventTurn, TaskFactRuntime, TaskFactSink, serve_task_facts};
use task_input::{TaskDetectorSteer, TaskInitialTurn};
use task_start::{
    TASK_RESTART_BUDGET, TaskSession, task_interrupt_params, validate_task_owner_scope,
};

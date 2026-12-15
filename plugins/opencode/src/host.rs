use crate::local_provider::LocalProvider;
use crate::{
    events::{self, EventConfig, EventHandle, EventStatus, InboxRecord, SteerVerdict, TurnFacts},
    native::{
        HttpOutcome, OpenCodeHttp, OwnedServer, SWARM_MCP_SERVER_NAME, ServerLaunch,
        client::server_native_directory,
        login::SessionStore,
        models::{
            MAX_MODEL_ID_BYTES, ReaderContext, run_canonical_models, run_model_metadata, run_models,
        },
        server::{
            ArchiveServerLaunch, RemoteAgentMcp, provider_config, stable_store_dir,
            validate_local_provider, validate_local_provider_environment,
        },
        types::{
            ConfigEntry, ConfigMcpServer, InboxUser, McpServerReadback, ModelRef, NativeModelEntry,
            PermissionRule, SessionInfo, mcp_header_digests,
        },
    },
};
use eliot_core::ErrorCode;
use eliot_core::api::HarnessModelEntry;
use eliot_core::{
    ContextItem, Error, ExecutionScope, FailureOrigin, InjectPoint, McpPolicy, Result, SecretPolicy,
};
use eliot_plugin::start_classification::{StartPoint, is_proven_no_effect, start_failure};
use eliot_plugin::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    InitializeParams, MAX_TEXT_BYTES, Peer, PeerClient, PluginManifest, RpcRequest,
    peer::journal::{self, Binding, Journal},
    protocol::{
        AgentModelCatalogue, AgentModelsParams, ModelListParams, ModelListPart,
        NativeArchiveParams, NativeDeleteParams, stream_sources,
    },
    retry::{Readiness, settle_readiness},
    session::{
        ModelSelection, ResumeSubject, StartEffectiveReadback, StartRequestedPlan,
        TargetEnvironment, agent_resume_subject, attach_reply_diagnostics, begin_stop, decode,
        ensure_dedicated_reader, ensure_fresh_start, ensure_no_start_input, ensure_reader_harness,
        frozen_start_profile, frozen_start_program, frozen_start_workspace,
        initialize_fields_valid, native_no_write, not_initialized, optional_profile_text,
        paths_equal, register_native_process, required_native_cmd, split_provider_model,
        start_effective_readback, start_ready_result, start_requested_plan, target_environment,
        unknown_snapshot, validate_binding, validate_identity, validate_source_plan,
        with_claimed_context, with_model_catalogue_diagnostic,
    },
    settle::settle_unproven_input,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
};
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, timeout_at},
};

mod archive;
mod commands;
mod mcp;
mod models;
mod runtime;
mod start;
pub(crate) mod task;

pub(crate) use runtime::run_attached;
pub use runtime::run_opencode;

use mcp::{
    gate_mcp_inventory, observe_mcp_servers, policy_from_snapshot, refuse_effective_owner_mcp,
    refuse_owner_project_mcp, winning_managed_mcp_server,
};
use models::{
    ModelCatalogueReadback, catalogue_entry_for, configure_switch_ref, launch_location_matches,
    launch_model_readback, local_provider_contains, model_ref_is, parse_configure_model,
    split_catalogue_model, start_config_override, start_local_provider, start_model_ref,
    validate_catalogue_effort, verify_local_effort, verify_start_catalogue,
};
use runtime::{
    AgentSession, FailedStart, Initialized, OpenCodePlugin, RPC_TIMEOUT, SessionPhase,
    native_io_blocked, retained_session,
};
use start::{ParsedStart, START_CATALOGUE_READY_BUDGET, START_ENVELOPE, phase_deadline};

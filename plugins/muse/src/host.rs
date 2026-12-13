mod catalogue;
mod command;
mod history;
mod launch;
mod metadata;
mod protocol;
mod runtime;
mod send;
mod snapshot;
mod start;
mod state;
mod steer;
mod task;

use crate::events::EventHandle;
use crate::native::types::{
    NativeApprovalListPendingParams, NativeApprovalListPendingResult, NativeInitializeParams,
    NativeModelEffortVariants, NativeSessionReadParams, NativeSessionReadResult,
    NativeTurnInputPart, NativeViewPageParams, NativeViewPageResult, is_contributor_model,
};
use crate::native::{NativeClient, NativeLaunch, NativeProcess};
use eliot_core::{
    Error, ErrorCode, ExecutionScope, FailureOrigin, InjectPoint, Result, SecretPolicy,
};
use eliot_plugin::peer::journal::{self, Binding, Journal};
use eliot_plugin::session::{
    decode, native_no_write, not_initialized, paths_equal, rejected_control, target_environment,
    unknown_control, validate_binding, validate_identity, with_model_catalogue_diagnostic,
};
use eliot_plugin::{AgentCommandParams, AgentCommandVerb, MAX_TEXT_BYTES, PeerClient};
use serde_json::{Value, json};
use std::{collections::HashSet, ffi::OsString, path::Path};
use tokio::{sync::watch, time::Instant};

/// Shared contextual error, kept under the local path for the
/// `native::client` test that pins `crate::host::contextual_error`.
pub(crate) use eliot_plugin::session::contextual_error;

use command::check_model_mode;
pub(crate) use history::{prove_owned_terminal_turn, read_view_gap};
use history::{
    read_effective_reasoning_effort, read_owned_session, read_owned_session_value, read_owned_turn,
    read_start_by_command, verify_resume_preflight, verify_task_resume_preflight,
};
use launch::native_initialize_params;
pub(crate) use protocol::{MAX_VIEW_PAGES, VIEW_PAGE_SIZE, muse_scope, new_command_id};
use protocol::{RPC_TIMEOUT, command_id_from_ulid, muse_manifest, muse_serve_args};
pub(crate) use runtime::run_attached;
pub use runtime::run_muse;
use send::session_read_proves_owned_idle;
use snapshot::adopt_resume_snapshot;
use state::{
    AgentSession, FailedStart, Initialized, InitializedNative, MusePlugin, RuntimeSource,
    SessionPhase,
};

//! Local Swarm RPC, daemon discovery and startup.
#![deny(unsafe_code)]

pub mod data_dir;
mod diagnostics;
mod identity;
mod ipc;
pub mod platform;
pub mod process;
mod rpc;
pub mod startup;

pub use data_dir::{
    DaemonInfo, DataDir, ForeignDataDirAce, daemon_info, data_dir_acl_report, owner_stopped,
    resolve_data_dir,
};
pub use diagnostics::{
    DaemonStartupFailure, config_startup_evidence as startup_config_evidence, daemon_failure_since,
    last_daemon_phase,
};
use eliot_core::ErrorCode;
pub use identity::{
    AGENT_DATA_DIR_ENV, AGENT_DATA_SCOPE_ENV, SHELL_IDENTITY_DISABLED_ENV, client_is_owner,
    identity_data_dirs_equal, identity_data_scope, inherited_local_owner_context,
    inherited_non_owner_context, normalize_identity_data_dir, require_attempt_identity,
};
pub use process::daemon_alive;
#[cfg(not(windows))]
pub use process::start_detached_daemon;
pub use rpc::{
    AgentMcpToolCall, CallTimings, CheckedCallError, CheckedReplyShape, CommandWait,
    CommandWaitObservation, MAX_RPC_FRAME_BYTES, cached_harness_ui, check_wait_command_binding,
    client_call, client_call_checked, client_call_measured, client_call_read_only,
    client_call_typed, client_call_with_agent_mcp_tool, client_call_with_explicit_agent_mcp_tool,
    client_call_with_owner_credential, client_call_with_remote_context, edit_triggers,
    extension_launch_profile, folder_intake, get_triggers, harness_ui, is_read_only,
    require_agent_identity, retryable_wait_read, unreadable_daemon_result,
    verify_explicit_agent_identity, wait_command, wait_pause, wait_read, wait_retry_jitter,
    wait_slices, wait_turn_binding,
};

fn io_error(action: &str, error: std::io::Error) -> eliot_core::Error {
    eliot_core::Error::new(ErrorCode::PlatformIo, format!("{action}: {error}"))
}

/// Metadata for an optional private path: a missing path is `Ok(None)` and
/// any other failure keeps the caller's action.
pub(crate) fn symlink_probe(
    path: &std::path::Path,
    action: &str,
) -> eliot_core::Result<Option<std::fs::Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io_error(action, error)),
    }
}

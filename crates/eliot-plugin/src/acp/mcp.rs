//! The scoped `eliot-swarm` MCP server entry an ACP session receives.

use std::{ffi::OsString, path::PathBuf};

use eliot_core::{Error, ErrorCode, Result, TaskAttemptStartParams};
use serde_json::{Value, json};

use crate::native_cli::{
    WORKER_SWARM_MCP_SERVER_NAME, require_agent_mcp_root, worker_swarm_mcp_args,
};

/// Agent-scoped swarm MCP server offered to one ACP session through
/// the ACP `session/new` / `session/load` `mcpServers` entries (official ACP
/// v1 schema `schema/v1/schema.json`: stdio entries carry name, command,
/// args and env, all required, and every Agent MUST support stdio).
/// The command is the current Eliot executable with the Agent-bound data
/// root; `--require-agent` enforces the scoped Agent identity and never
/// falls back to Owner auth. The ACP stdio entry carries that identity in its
/// per-session `env` list, so shell tools do not inherit it.
pub struct SwarmMcp {
    name: String,
    command: PathBuf,
    data_dir: PathBuf,
    environment: Vec<(OsString, OsString)>,
    task_attempt: bool,
}

impl SwarmMcp {
    pub fn require(
        environment: &[(OsString, OsString)],
        agent_id: &str,
        generation: i64,
    ) -> Result<Self> {
        let data_dir = require_agent_mcp_root(
            environment,
            agent_id,
            generation,
            &format!(
                "{} MCP requires the matching inherited Agent generation identity",
                super::vendor::label()
            ),
            &format!(
                "{} MCP requires the Agent-bound Eliot data root",
                super::vendor::label()
            ),
        )?;
        let command = std::env::current_exe().map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                format!(
                    "could not locate the current Eliot executable for {} MCP",
                    super::vendor::label()
                ),
            )
        })?;
        if !command.is_absolute() || !command.is_file() {
            return Err(Error::new(
                ErrorCode::PlatformIo,
                format!(
                    "the current Eliot executable for {} MCP is unavailable",
                    super::vendor::label()
                ),
            ));
        }
        Ok(Self {
            name: WORKER_SWARM_MCP_SERVER_NAME.to_owned(),
            command,
            data_dir,
            environment: environment.to_vec(),
            task_attempt: false,
        })
    }

    pub fn for_task(params: &TaskAttemptStartParams) -> Result<Self> {
        let data_dir = PathBuf::from(&params.task_data_root);
        if !data_dir.is_absolute() || !data_dir.is_dir() {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!(
                    "{} Task MCP requires the Attempt data root",
                    super::vendor::label()
                ),
            ));
        }
        let command = std::env::current_exe().map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                format!(
                    "could not locate Eliot for {} Task MCP",
                    super::vendor::label()
                ),
            )
        })?;
        Ok(Self {
            name: WORKER_SWARM_MCP_SERVER_NAME.to_owned(),
            command,
            data_dir,
            environment: [
                ("ELIOT_TASK_CREDENTIAL", params.task_credential.as_str()),
                ("ELIOT_TASK_DATA_SCOPE", params.task_data_scope.as_str()),
                ("ELIOT_TASK_ID", params.scope.task.as_str()),
                ("ELIOT_TASK_ATTEMPT_ID", params.scope.attempt_id.as_str()),
                ("ELIOT_TASK_OP_ID", params.scope.op_id.as_str()),
            ]
            .into_iter()
            .map(|(name, value)| (name.into(), value.into()))
            .collect(),
            task_attempt: true,
        })
    }

    /// A harness which also supports scoped CLI calls must give the shell
    /// the same Attempt identity, never a fallback to the local Owner.
    pub fn environment(&self) -> &[(OsString, OsString)] {
        &self.environment
    }

    pub fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }

    /// The exact ACP `McpServer` stdio entry for `session/new` / `session/load`.
    pub fn entry(&self) -> Result<Value> {
        let command = self.command.to_str().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!(
                    "{} MCP executable path is not UTF-8",
                    super::vendor::label()
                ),
            )
        })?;
        let data_dir = self.data_dir.to_str().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{} MCP data-root path is not UTF-8", super::vendor::label()),
            )
        })?;
        Ok(json!({
            "name": self.name,
            "command": command,
            "args": worker_swarm_mcp_args(data_dir, self.task_attempt),
            "env": self.environment.iter().map(|(name, value)| json!({
                "name": name.to_string_lossy(),
                "value": value.to_string_lossy(),
            })).collect::<Vec<_>>(),
        }))
    }
}

/// Binds a one-use ACP bootstrap challenge to the credential actually used
/// by the stdio bridge. No credential travels in the acknowledgement.
pub fn bridge_receipt(nonce: &str, credential: &str) -> Result<[u8; 32]> {
    eliot_core::canonical_json_sha256(&json!([nonce, credential]))
        .map_err(|_| Error::new(ErrorCode::Internal, "MCP proof encoding failed"))
}

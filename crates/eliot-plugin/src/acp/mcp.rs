//! The scoped `eliot-swarm` MCP server entry an ACP session receives.

use std::{ffi::OsString, path::PathBuf};

use eliot_core::{Error, ErrorCode, Result, TaskAttemptStartParams};
use serde_json::json;

use crate::native_cli::{
    WORKER_SWARM_MCP_SERVER_NAME, unique_environment_value, worker_swarm_mcp_args,
};

use agent_client_protocol_schema::{EnvVariable, McpServer, McpServerStdio};

pub struct SwarmMcp {
    data_dir: PathBuf,
    pub environment: Vec<(OsString, OsString)>,
    task_attempt: bool,
}

impl SwarmMcp {
    pub fn for_agent(
        params: &crate::AgentStartParams,
        env: &mut crate::session::TargetEnvironment,
    ) -> Result<Self> {
        let agent = crate::session::agent_mcp_environment(
            params.mcp_environment.as_ref(),
            &params.agent_id,
            params.generation,
            super::vendor::label(),
        )?;
        env.secrets.extend(agent.secrets);
        // agent_mcp_environment already verified this identity and data root.
        let data_dir = unique_environment_value(&agent.variables, "ELIOT_HOME")
            .expect("verified MCP home")
            .into();
        Ok(Self {
            data_dir,
            environment: agent.variables,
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
        Ok(Self {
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

    pub fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }

    /// The exact ACP `McpServer` stdio entry for `session/new` / `session/load`.
    pub fn entry(&self) -> Result<McpServer> {
        let command = std::env::current_exe()
            .map_err(|_| Error::new(ErrorCode::PlatformIo, "Cannot locate Swarm MCP executable"))?;
        let root = self
            .data_dir
            .to_str()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "MCP data root is not UTF-8"))?;
        let env = self
            .environment
            .iter()
            .map(|(name, value)| EnvVariable::new(name.to_string_lossy(), value.to_string_lossy()))
            .collect();
        let entry = McpServerStdio::new(WORKER_SWARM_MCP_SERVER_NAME, command)
            .args(worker_swarm_mcp_args(root, self.task_attempt).into())
            .env(env);
        Ok(McpServer::Stdio(entry))
    }
}

/// Binds a one-use ACP bootstrap challenge to the credential actually used
/// by the stdio bridge. No credential travels in the acknowledgement.
pub fn bridge_receipt(nonce: &str, credential: &str) -> Result<[u8; 32]> {
    eliot_core::canonical_json_sha256(&json!([nonce, credential]))
        .map_err(|_| Error::new(ErrorCode::Internal, "MCP proof encoding failed"))
}

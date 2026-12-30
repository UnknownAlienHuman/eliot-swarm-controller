use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::native_cli::{
    WORKER_SWARM_MCP_SERVER_NAME, unique_environment_value, worker_swarm_mcp_args,
};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
};

pub(crate) struct ClaudeMcpConfigFile {
    path: PathBuf,
}

impl ClaudeMcpConfigFile {
    // The CLI expands the token in its environment, never from the file.
    pub fn create(
        instance_dir: &Path,
        swarm_binary: &Path,
        data_root: &Path,
        environment: &[(OsString, OsString)],
        agent_mcp_url: Option<&str>,
        task: bool,
        mut servers: serde_json::Map<String, Value>,
    ) -> Result<Self> {
        if !instance_dir.is_absolute() || !data_root.is_absolute() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude MCP needs absolute instance and data paths",
            ));
        }
        let token_reference = format!("${{{}}}", crate::settings::load()?.env.mcp_token);
        let server = if let Some(url) = agent_mcp_url {
            validate_agent_mcp_url(url)?;
            let header = |name| {
                unique_environment_value(environment, name).map(|value| value.to_string_lossy())
            };
            json!({"type":"http","url":url,"headers":{
                "x-eliot-agent-id":header("ELIOT_AGENT_ID"),
                "x-eliot-agent-generation":header("ELIOT_AGENT_GENERATION"),
                "Authorization":format!("Bearer {token_reference}")
            }})
        } else {
            let mut variables = json!({});
            for (name, value) in environment {
                let key = name.to_string_lossy();
                variables[key.as_ref()] = if key.eq_ignore_ascii_case("ELIOT_AGENT_TOKEN")
                    || key.eq_ignore_ascii_case("ELIOT_TASK_CREDENTIAL")
                {
                    json!(token_reference)
                } else {
                    json!(value.to_string_lossy())
                };
            }
            let args = worker_swarm_mcp_args(&data_root.to_string_lossy(), task);
            json!({"command":swarm_binary.to_string_lossy(),"args":args,"env":variables})
        };
        servers.insert(WORKER_SWARM_MCP_SERVER_NAME.into(), server);
        let config = json!({"mcpServers":servers});
        let path = instance_dir.join("claude-mcp-config.json");
        eliot_plugin::install::write_new_file(
            &path,
            config.to_string().as_bytes(),
            || Error::new(ErrorCode::PlatformIo, "could not create Claude MCP config"),
            || Error::new(ErrorCode::PlatformIo, "could not write Claude MCP config"),
        )?;
        Ok(Self { path })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn owner_rules_path(&self) -> PathBuf {
        self.path.with_file_name("owner-rules.md")
    }
}

fn validate_agent_mcp_url(url: &str) -> Result<()> {
    let port = url
        .strip_prefix("http://127.0.0.1:")
        .and_then(|url| url.strip_suffix("/mcp"))
        .filter(|port| port.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|port| port.parse::<u16>().ok());
    if port.is_none_or(|port| port == 0) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Claude Agent MCP bridge URL must target 127.0.0.1 with an explicit port and /mcp path",
        ));
    }
    Ok(())
}

impl Drop for ClaudeMcpConfigFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.owner_rules_path());
        let _ = fs::remove_file(&self.path);
    }
}

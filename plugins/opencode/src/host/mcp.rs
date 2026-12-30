use eliot_core::{Error, ErrorCode, McpPolicy, Result};
use serde_json::Value;
use tokio::{
    net::UdpSocket,
    time::{Instant, timeout_at},
};

pub(super) fn policy_from_snapshot(profile: &serde_json::Map<String, Value>) -> Result<McpPolicy> {
    let policy = McpPolicy::parse_snapshot(profile).map_err(|error| {
        Error::new(
            ErrorCode::ProfileError,
            format!("OpenCode {}", error.message),
        )
    })?;
    let allow = eliot_core::parse_snapshot_allow_list(profile).map_err(|error| {
        Error::new(
            ErrorCode::ProfileError,
            format!("OpenCode {}", error.message),
        )
    })?;
    if !allow.is_empty() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "OpenCode mcp_allow has no selective-inclusion mapping",
        ));
    }
    Ok(policy)
}

pub(super) fn refuse_owner_project_mcp(
    workspace: &std::path::Path,
    controller_executable: &std::path::Path,
    cloud_mcp_hostname: Option<&str>,
) -> Result<()> {
    let entries = crate::project_mcp::scan_project_mcp(workspace)?;
    let hits = crate::project_mcp::find_owner_entries(
        &entries,
        controller_executable.to_str(),
        cloud_mcp_hostname,
    );
    if let Some(hit) = hits.first() {
        return Err(Error::new(
            ErrorCode::ProfileError,
            crate::project_mcp::owner_refusal_reason(hit),
        ));
    }
    Ok(())
}

/// A single, launch-local challenge carried only by this stdio entry.
/// The MCP process authenticates against Swarm and completes initialize
/// before acknowledging. No file, reusable port or credential in config.
pub(super) struct Proof {
    socket: UdpSocket,
    expected: [u8; 32],
}

impl Proof {
    pub fn issue(entry: &mut Value) -> Result<Self> {
        let settings = crate::settings::load()?;
        let socket = std::net::UdpSocket::bind(("127.0.0.1", 0)).map_err(|_| unavailable())?;
        socket.set_nonblocking(true).map_err(|_| unavailable())?;
        let socket = UdpSocket::from_std(socket).map_err(|_| unavailable())?;
        let port = socket.local_addr().map_err(|_| unavailable())?.port();
        let nonce = ulid::Ulid::generate().to_string();
        let credential = entry["env"]
            .as_array()
            .and_then(|items| {
                items.iter().find(|item| {
                    item["name"].as_str().is_some_and(|name| {
                        settings
                            .env
                            .mcp_credential_names
                            .iter()
                            .any(|known| known == name)
                    })
                })
            })
            .and_then(|item| item["value"].as_str())
            .ok_or_else(unavailable)?;
        let expected = eliot_plugin::acp::mcp::bridge_receipt(&nonce, credential)?;
        entry["env"]
            .as_array_mut()
            .ok_or_else(unavailable)?
            .push(serde_json::json!({
                "name":settings.env.mcp_challenge,"value":format!("{port}:{nonce}")
            }));
        Ok(Self { socket, expected })
    }

    pub async fn verify(&self, until: Instant) -> Result<()> {
        let mut ack = [0; 33];
        let len = timeout_at(until, self.socket.recv(&mut ack))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
        if ack[..len] != self.expected {
            return Err(unavailable());
        }
        Ok(())
    }
}

fn unavailable() -> Error {
    Error::new(
        ErrorCode::NativeReadback,
        "OpenCode did not prove the scoped Swarm MCP connection",
    )
}

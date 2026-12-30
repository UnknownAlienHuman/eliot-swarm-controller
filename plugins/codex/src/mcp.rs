//! Codex worker MCP policy and spawn overrides.

use eliot_core::ErrorCode;
use eliot_core::{Error, McpPolicy, Result, SecretPolicy};
use serde_json::Value;

/// An enumerated owner server name is addressable as a `-c` override path
/// segment only when it cannot disturb neighbouring keys. Codex splits
/// override paths on literal dots before decoding, so dotted (or otherwise
/// structured) names cannot be disabled that way.
pub(super) fn is_addressable_override_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= eliot_core::MAX_MCP_SERVER_NAME_LEN
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// Effective transport and identity fields for one native MCP server.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EffectiveMcpServer {
    pub(super) name: String,
    pub(super) command: Option<String>,
    pub(super) url: Option<String>,
    pub(super) args: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EffectiveMcpPlugin {
    pub(super) id: String,
    pub(super) enabled: bool,
}

pub(super) fn worker_disables(
    surface: &crate::discovery::EffectiveMcpSurface,
    allow: Option<&[String]>,
    own: &str,
    secrets: &[String],
    exe: Option<&str>,
    host: Option<&str>,
) -> Result<(Vec<EffectiveMcpServer>, Vec<String>)> {
    let mut servers = Vec::new();
    let mut plugins = Vec::new();
    let policy = SecretPolicy::new(secrets.iter());
    for server in &surface.servers {
        let owner = eliot_core::is_owner_swarm_server(
            server.command.as_deref(),
            server.args.as_deref(),
            server.url.as_deref(),
            exe,
            host,
        );
        if allow.is_some_and(|list| list.contains(&server.name)) && owner {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "mcp_allow includes the Owner Swarm server",
            ));
        }
        if server.name == own || (!owner && allow.is_none_or(|a| a.contains(&server.name))) {
            continue;
        }
        if !is_addressable_override_name(&server.name)
            || (server.command.is_none() && server.url.is_none())
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex cannot disable this MCP server",
            ));
        }
        if policy.contains_value(&serde_json::json!([server.command, server.url])) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Secret in MCP transport",
            ));
        }
        servers.push(server.clone());
    }
    let mcp_settings = crate::settings::load_or_defaults().mcp;
    let mut suppress = |name: &str| {
        if !servers.iter().any(|s| s.name == name) {
            servers.push(EffectiveMcpServer {
                name: name.into(),
                command: Some(mcp_settings.disabled_command.clone()),
                args: None,
                url: None,
            });
        }
    };
    for name in eliot_core::SWARM_RESERVED_SERVER_NAMES {
        suppress(name);
    }
    if let Some(allow) = allow {
        if !allow.iter().any(|s| s == &mcp_settings.suppressed_server) {
            suppress(&mcp_settings.suppressed_server.clone());
        }
        for plugin in surface.plugins.iter().filter(|p| p.enabled) {
            let server = match mcp_settings
                .bundled_plugin_ids
                .iter()
                .position(|id| id == &plugin.id)
            {
                Some(index) => mcp_settings.bundled_server_names[index].as_str(),
                _ => continue,
            };
            if !allow.iter().any(|s| s == server || *s == plugin.id) {
                plugins.push(plugin.id.clone());
            }
        }
    }
    Ok((servers, plugins))
}
pub(super) fn policy_from_profile(
    profile: &serde_json::Map<String, Value>,
) -> Result<(McpPolicy, Vec<String>)> {
    let policy = McpPolicy::parse_snapshot(profile)
        .map_err(|error| Error::new(ErrorCode::ProfileError, format!("Codex {}", error.message)))?;
    let allow = eliot_core::parse_snapshot_allow_list(profile)
        .map_err(|error| Error::new(ErrorCode::ProfileError, format!("Codex {}", error.message)))?;
    Ok((policy, allow))
}

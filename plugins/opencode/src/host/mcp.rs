use super::*;

impl OpenCodePlugin {
    /// Create and resume share the effective transport proof. Only strict
    /// launches settle native inventory; ordinary inherit leaves connection
    /// state to OpenCode without waiting for an optional bridge.
    pub(super) async fn prove_agent_mcp(
        parsed: &ParsedStart,
        session: &AgentSession,
        cutoff: Instant,
    ) -> Result<(Value, bool)> {
        let inherit = parsed.requested_mcp_policy == McpPolicy::Inherit;
        let (mcp_servers, mcp_servers_verified, inventory) = if inherit {
            (Value::Null, false, None)
        } else {
            let timing = crate::native::startup::Step::new("mcp_inventory");
            let observation =
                observe_mcp_servers(session.server.http(), phase_deadline(cutoff, RPC_TIMEOUT))
                    .await;
            drop(timing);
            gate_mcp_inventory(observation.2.as_deref())?;
            observation
        };
        if parsed.goal_audit_read_only
            && inventory.as_deref().is_none_or(|servers| {
                servers
                    .iter()
                    .any(|server| matches!(server.status.status.as_str(), "connected" | "pending"))
            })
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode Goal audit requires an empty serving MCP inventory",
            ));
        }
        let documents = session
            .server
            .http()
            .get_config(phase_deadline(cutoff, RPC_TIMEOUT))
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeReadback,
                    format!(
                        "OpenCode managed MCP transport readback failed ({})",
                        error.message
                    ),
                )
            })?;
        refuse_effective_owner_mcp(
            &documents,
            parsed.swarm_executable.to_str(),
            parsed.mcp_cloud_hostname.as_deref(),
            None,
        )?;
        if parsed.goal_audit_read_only
            && documents.iter().any(|document| {
                document
                    .info
                    .as_ref()
                    .and_then(|info| info.mcp.as_ref())
                    .is_some_and(|mcp| !mcp.servers.is_empty())
            })
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode Goal audit found an effective MCP server definition",
            ));
        }
        if inherit {
            gate_inherited_mcp_config(&documents)?;
            if winning_managed_mcp_server(&documents).is_some_and(|server| !server.disabled) {
                verify_managed_mcp_transport(&documents, parsed)?;
            }
        } else if inventory.as_deref().is_some_and(|servers| {
            servers
                .iter()
                .any(|server| server.is_serving(SWARM_MCP_SERVER_NAME))
        }) {
            verify_managed_mcp_transport(&documents, parsed)?;
        }
        Ok((mcp_servers, mcp_servers_verified))
    }
}

/// Read the frozen worker MCP policy back. The owned serve is already
/// isolated from the owner's global config, so both policies serve the
/// Agent-scoped server unless the workspace project layer widens it; the
/// policy is still read (malformed snapshots fail closed) and reported.
/// OpenCode has no selective-inclusion mapping, so a non-empty allow list
/// fails closed instead of being silently dropped. The project layer is
/// scanned for owner-identity entries before the session exists.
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

/// Strict-launch MCP readback. Poll until the managed entry connects,
/// reaches a terminal status, or the settle cap expires. Retain only names
/// and the connected verdict; startup policy is checked by the caller.
pub(super) async fn observe_mcp_servers(
    http: &OpenCodeHttp,
    deadline: Instant,
) -> (Value, bool, Option<Vec<McpServerReadback>>) {
    let observation = settle_readiness(deadline, async |cap| {
        let read_timing = crate::native::startup::Step::new("mcp_inventory_read");
        let readback = http.list_mcp_servers(cap).await;
        drop(read_timing);
        let Ok(servers) = readback else {
            return Readiness::Unavailable;
        };
        match mcp_settle(&servers) {
            McpSettle::Connected => {
                drop(crate::native::startup::Step::new("managed_mcp_connected"));
                Readiness::Settled((servers, true))
            }
            McpSettle::Terminal => Readiness::Settled((servers, false)),
            McpSettle::KeepPolling => Readiness::Pending((servers, false)),
        }
    })
    .await;
    match observation {
        Some((servers, connected)) => (mcp_names(&servers), connected, Some(servers)),
        None => (Value::Null, false, None),
    }
}

/// Refuse the start when any workspace-inherited project MCP layer
/// contributes the owner Swarm identity under any name. The owned serve
/// already merged those layers, so the scan runs before the native session
/// exists (create) or before the retained session is touched (resume), in
/// every policy. No project file is read beyond the documented names, and
/// none is ever edited.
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

/// Refuse the start when any effective `mcp.servers` entry carries the
/// owner Swarm identity under any name. The pre-create file scan only sees
/// project layers, but managed, system, global and integration layers also
/// merge natively (managed settings load last and override everything in
/// `packages/core/src/config.ts`), so a differently named owner transport
/// there escapes both that scan and the reserved-name inventory gate under
/// `inherit`. The winning documents prove its absence. The Agent-scoped
/// entry (`swarm mcp --require-agent`) never matches: it is not the owner
/// identity.
pub(super) fn refuse_effective_owner_mcp(
    documents: &[ConfigEntry],
    controller_executable: Option<&str>,
    cloud_mcp_hostname: Option<&str>,
    task_argv: Option<&[String]>,
) -> Result<()> {
    for document in documents {
        let Some(servers) = document
            .info
            .as_ref()
            .and_then(|info| info.mcp.as_ref())
            .map(|mcp| &mcp.servers)
        else {
            continue;
        };
        for (name, server) in servers {
            if name == SWARM_MCP_SERVER_NAME
                && task_argv.is_some_and(|argv| {
                    server.command.as_deref() == Some(argv)
                        && server.url.is_none()
                        && server.environment.as_ref().is_none_or(|env| env.is_empty())
                })
            {
                continue;
            }
            let owned = match server.command.as_deref() {
                Some([head, tail @ ..]) => eliot_core::is_owner_swarm_server(
                    Some(head.as_str()),
                    Some(tail),
                    server.url.as_deref(),
                    controller_executable,
                    cloud_mcp_hostname,
                ),
                _ => eliot_core::is_owner_swarm_server(
                    None,
                    None,
                    server.url.as_deref(),
                    controller_executable,
                    cloud_mcp_hostname,
                ),
            };
            if owned {
                let origin = document.path.as_deref().unwrap_or("effective config");
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    format!(
                        "OpenCode effective MCP layer contributes the owner Swarm MCP server {name:?} from {origin}"
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Inherit checks reserved aliases in the winning configuration instead
/// of waiting for them to become serving. Native config folds later
/// documents over earlier definitions with the same name.
fn gate_inherited_mcp_config(documents: &[ConfigEntry]) -> Result<()> {
    let mut aliases = std::collections::BTreeMap::new();
    for (name, server) in documents
        .iter()
        .filter(|entry| entry.entry_type == "document")
        .filter_map(|entry| entry.info.as_ref()?.mcp.as_ref())
        .flat_map(|mcp| &mcp.servers)
    {
        if name.as_str() != SWARM_MCP_SERVER_NAME && eliot_core::is_swarm_reserved_server_name(name)
        {
            aliases.insert(name, server);
        }
    }
    if let Some((name, _)) = aliases.into_iter().find(|(_, server)| !server.disabled) {
        return Err(Error::new(
            ErrorCode::ProfileError,
            format!("OpenCode inherit MCP found a reserved Swarm native server {name:?}"),
        ));
    }
    Ok(())
}

/// Minimal inventory requires readback and refuses any other serving
/// native server. Task separately requires its own exact connection.
pub(super) fn gate_mcp_inventory(servers: Option<&[McpServerReadback]>) -> Result<()> {
    let Some(servers) = servers else {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            "OpenCode MCP inventory read failed (no native inventory query succeeded)",
        ));
    };
    for server in servers {
        if server.name != SWARM_MCP_SERVER_NAME
            && matches!(server.status.status.as_str(), "connected" | "pending")
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!(
                    "OpenCode minimal MCP found an unexpected serving native server {:?}",
                    server.name
                ),
            ));
        }
    }
    Ok(())
}

/// Change only the generated local MCP document. Use a reference only
/// when the exact canonical token is already in the owned serve environment.
/// Keep ParsedStart's resolved values for the unchanged runtime transport proof.
pub(super) fn render_managed_mcp_environment(
    can_reference: bool,
    serving: &[(OsString, OsString)],
    mcp: &[(OsString, OsString)],
) -> Vec<(OsString, OsString)> {
    let mut rendered = mcp.to_vec();
    let token_name = "ELIOT_AGENT_TOKEN";
    let unique = eliot_plugin::native_cli::unique_environment_value;
    if can_reference
        && serving.iter().any(|(name, _)| name == token_name)
        && let Some(token) = unique(serving, token_name)
        && unique(mcp, token_name) == Some(token)
        && token.to_str().is_some_and(|value| {
            !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
        && let Some((_, output)) = rendered.iter_mut().find(|(name, _)| name == token_name)
    {
        *output = OsString::from(RemoteAgentMcp::TOKEN_REFERENCE);
    }
    rendered
}

/// The managed Agent-scoped MCP transport the plugin generated: the exact
/// local stdio command argv for `SWARM_MCP_SERVER_NAME`, rebuilt from the
/// frozen start admission (the same values rendered into the per-Agent
/// config document by `agent_config_json`).
fn managed_mcp_command(parsed: &ParsedStart) -> Vec<String> {
    vec![
        parsed.swarm_executable.to_string_lossy().into_owned(),
        "--data-dir".to_owned(),
        parsed.swarm_data_dir.to_string_lossy().into_owned(),
        "mcp".to_owned(),
        "--require-agent".to_owned(),
    ]
}

fn managed_mcp_environment(parsed: &ParsedStart) -> std::collections::HashMap<String, String> {
    parsed
        .swarm_mcp_environment
        .iter()
        .map(|(name, value)| {
            (
                name.to_string_lossy().into_owned(),
                value.to_string_lossy().into_owned(),
            )
        })
        .collect()
}

/// The winning effective `mcp.servers` transport for the managed
/// Agent-scoped entry: the highest-precedence effective document defining
/// it wins, mirroring the native fold where later documents replace earlier
/// ones for the same server name. `None` when no effective document defines
/// the entry at all.
pub(super) fn winning_managed_mcp_server(documents: &[ConfigEntry]) -> Option<&ConfigMcpServer> {
    documents
        .iter()
        .filter(|entry| entry.entry_type == "document")
        .filter_map(|entry| {
            entry
                .info
                .as_ref()
                .and_then(|info| info.mcp.as_ref())
                .and_then(|mcp| mcp.servers.get(SWARM_MCP_SERVER_NAME))
        })
        .next_back()
}

/// Prove the serving managed entry still runs the exact generated
/// transport: a same-name entry from any inherited layer (ancestor direct
/// file, `.opencode/` project directory, or machine scope outside the file
/// scan) replaces the managed document entry natively, while the inventory
/// gate only sees the name and status. The winning definition must match
/// the generated argv and environment or the exact loopback route and headers.
fn verify_managed_mcp_transport(documents: &[ConfigEntry], parsed: &ParsedStart) -> Result<()> {
    let server = winning_managed_mcp_server(documents).ok_or_else(|| {
        Error::new(
            ErrorCode::ProfileError,
            "OpenCode managed MCP entry has no effective transport",
        )
    })?;
    let transport_ok = if let Some(remote) = &parsed.remote_mcp {
        let token = eliot_plugin::native_cli::unique_environment_value(
            &parsed.environment,
            "ELIOT_AGENT_TOKEN",
        )
        .and_then(std::ffi::OsStr::to_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "OpenCode shared Agent MCP identity is incomplete",
            )
        })?;
        server.server_type.as_deref() == Some("remote")
            && server.url.as_deref() == Some(remote.url.as_str())
            && server.command.is_none()
            && server.environment.is_none()
            && server.header_digests.as_ref().is_some_and(|headers| {
                *headers == mcp_header_digests(remote.headers(RemoteAgentMcp::TOKEN_REFERENCE))
                    || *headers == mcp_header_digests(remote.headers(token))
            })
    } else {
        let expected_environment = managed_mcp_environment(parsed);
        server
            .server_type
            .as_deref()
            .is_none_or(|kind| kind == "local")
            && server.command.as_ref() == Some(&managed_mcp_command(parsed))
            && server.url.as_deref().is_none_or(str::is_empty)
            && (server.environment.as_ref() == Some(&expected_environment)
                || (expected_environment.is_empty() && server.environment.is_none()))
    };
    if !transport_ok {
        return Err(Error::new(
            ErrorCode::ProfileError,
            format!(
                "OpenCode serving {:?} entry does not run the managed Agent transport",
                SWARM_MCP_SERVER_NAME
            ),
        ));
    }
    Ok(())
}

/// Settle decision for one installed-inventory observation: the poll
/// stops on `Connected` (verified) or `Terminal` (unverified now) and
/// continues on `KeepPolling` (absent or still connecting).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum McpSettle {
    Connected,
    Terminal,
    KeepPolling,
}

fn mcp_settle(servers: &[McpServerReadback]) -> McpSettle {
    if servers
        .iter()
        .any(|server| server.is_connected(SWARM_MCP_SERVER_NAME))
    {
        return McpSettle::Connected;
    }
    if servers.iter().any(|server| {
        server.name == SWARM_MCP_SERVER_NAME
            && matches!(
                server.status.status.as_str(),
                "failed" | "disabled" | "needs_auth"
            )
    }) {
        return McpSettle::Terminal;
    }
    McpSettle::KeepPolling
}

/// Installed-inventory server names for the effective record.
fn mcp_names(servers: &[McpServerReadback]) -> Value {
    json!(
        servers
            .iter()
            .map(|server| server.name.as_str())
            .collect::<Vec<&str>>()
    )
}

#[cfg(test)]
mod local_mcp_environment_tests {
    use super::*;

    #[test]
    fn config_reference_requires_the_exact_existing_serving_token() {
        fn entry(name: &str, value: &str) -> (OsString, OsString) {
            (OsString::from(name), OsString::from(value))
        }

        let token = "ELIOT_AGENT_TOKEN";
        let original = [
            entry(token, "SyntheticAlpha123"),
            entry("OTHER", "unchanged"),
        ];
        let matching = [entry(token, "SyntheticAlpha123")];
        let reference = render_managed_mcp_environment(true, &matching, &original);
        assert_eq!(
            reference,
            [
                entry(token, RemoteAgentMcp::TOKEN_REFERENCE),
                original[1].clone()
            ]
        );
        assert_eq!(original[0], matching[0]);

        for (allowed, serving) in [
            (false, matching.to_vec()),
            (true, vec![]),
            (true, vec![entry(token, "WrongToken456")]),
            (true, vec![matching[0].clone(), matching[0].clone()]),
            (true, vec![entry("eliot_agent_token", "SyntheticAlpha123")]),
        ] {
            assert_eq!(
                render_managed_mcp_environment(allowed, &serving, &original),
                original
            );
        }
        let dirty = [entry(token, r#"needs"escaping"#)];
        assert_eq!(render_managed_mcp_environment(true, &dirty, &dirty), dirty);
        let duplicates = [original[0].clone(), original[0].clone()];
        assert_eq!(
            render_managed_mcp_environment(true, &matching, &duplicates),
            duplicates
        );
    }
}

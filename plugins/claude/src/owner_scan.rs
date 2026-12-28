//! Owner MCP source scan for the Claude `inherit` policy and the
//! `minimal` selective-inclusion allow list.
//!
//! `inherit` keeps ordinary native MCP precedence. Preflight uses the shared
//! `eliot_core::is_owner_swarm_server` rule as a best-effort guard for direct
//! Owner transports and refuses sources it cannot scan. Daemon authentication
//! owns the authority boundary.
//! The native launch additionally denies the configured owner HTTP hostname
//! across settings scopes.
//!
//! The scan covers the effective user settings/config root and the native
//! workspace project/local scopes. Managed files, installed plugins and
//! enabled account connectors are refused when they cannot be enumerated.
//! Under `minimal`, only the user-level sources resolve the frozen
//! `mcp_allow` names for the per-run `--mcp-config` file; unknown names
//! fail closed like the other selective-inclusion harnesses. Plain literal
//! entry strings ride the worker environment as `${VAR}` references;
//! owner-written `${VAR}` strings, mixed with literal text or not, stay
//! verbatim. The machine-managed user config streams only its MCP tables,
//! so the native state caches beside them never trip the document bound.

use eliot_core::ErrorCode;
use std::path::{Path, PathBuf};

use eliot_core::Result;
use serde_json::{Map as JsonMap, Value};

use eliot_plugin::owner_scan as shared_scan;
use eliot_plugin::session::is_secret_name;

/// Bound for one owner MCP source file read. Larger, unreadable or
/// unparseable files fail the start closed instead of scanning blind.
pub const MAX_OWNER_SCAN_BYTES: usize = shared_scan::MAX_SCAN_BYTES;

/// Bound for one owner MCP source: more entries fail closed instead of
/// truncating the scan.
pub const MAX_OWNER_SERVERS: usize = shared_scan::MAX_SCAN_SERVERS;

/// One owner-side MCP server entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerMcpEntry {
    pub name: String,
    pub command: Option<String>,
    pub args: Option<Vec<String>>,
    pub url: Option<String>,
    pub source: &'static str,
}

/// Windows Claude uses USERPROFILE; Unix uses HOME.
fn owner_home() -> Option<PathBuf> {
    std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
        .map(PathBuf::from)
        .filter(|home| home.is_absolute())
}

/// Raw `mcpServers` entries across the owner sources: every name with its
/// entry value and source kind, sorted by name. Under `minimal` only the
/// user-level sources resolve: a worktree file is Agent-writable and may be
/// committed, so it must not supply the command for an allowed name. The
/// inherit projection keeps the full native precedence, worktree included.
fn raw_owner_mcp_sources(
    workspace: &Path,
    root: &Path,
    config_file: &Path,
    minimal: bool,
) -> Result<Vec<(String, Value, &'static str)>> {
    let mut entries = Vec::new();
    collect_source(
        &mut entries,
        &root.join("settings.json"),
        "user settings",
        None,
        minimal,
    )?;
    let project = workspace
        .ancestors()
        .find(|directory| directory.join(".git").exists())
        .unwrap_or(workspace);
    if minimal {
        collect_minimal_user_config(&mut entries, config_file, workspace, project)?;
    } else {
        collect_source(
            &mut entries,
            config_file,
            "user config",
            Some((workspace, project)),
            false,
        )?;
    }
    if !minimal {
        collect_source(
            &mut entries,
            &project.join(".mcp.json"),
            "project .mcp.json",
            None,
            minimal,
        )?;
        collect_source(
            &mut entries,
            &workspace.join(".claude/settings.json"),
            "project settings",
            None,
            minimal,
        )?;
        collect_source(
            &mut entries,
            &workspace.join(".claude/settings.local.json"),
            "project local settings",
            None,
            minimal,
        )?;
        if project != workspace {
            collect_source(
                &mut entries,
                &project.join(".claude/settings.local.json"),
                "repository local settings",
                None,
                minimal,
            )?;
        }
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(entries)
}

fn scan_owner_mcp_sources(
    workspace: &Path,
    root: &Path,
    config_file: &Path,
) -> Result<Vec<OwnerMcpEntry>> {
    let mut entries = Vec::new();
    for (name, entry, source) in raw_owner_mcp_sources(workspace, root, config_file, false)? {
        let Some(object) = entry.as_object() else {
            continue;
        };
        if ["command", "url"].iter().any(|field| {
            object
                .get(*field)
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains("${"))
        }) || object
            .get("args")
            .and_then(Value::as_array)
            .is_some_and(|args| {
                args.iter()
                    .any(|arg| arg.as_str().is_some_and(|text| text.contains("${")))
            })
        {
            return Err(incomplete(
                "an MCP command, argument, or URL uses native environment expansion",
            ));
        }
        let (command, args) =
            shared_scan::project_string_command_args(object.get("command"), object.get("args"));
        entries.push(OwnerMcpEntry {
            name,
            command,
            args,
            url: object.get("url").and_then(Value::as_str).map(str::to_owned),
            source,
        });
        shared_scan::ensure_total_entries(
            entries.len(),
            MAX_OWNER_SERVERS,
            "Claude owner MCP sources exceed their bound",
        )?;
    }
    Ok(entries)
}

fn same_project_scope(left: &Path, right: &Path) -> bool {
    #[cfg(windows)]
    {
        let normalize = |path: &Path| {
            let text = path.to_string_lossy().replace('\\', "/");
            text.strip_prefix("//?/")
                .unwrap_or(&text)
                .trim_end_matches('/')
                .to_lowercase()
        };
        normalize(left) == normalize(right)
    }
    #[cfg(not(windows))]
    {
        left == right
    }
}

/// User settings root and user config file for the owner Claude MCP
/// sources: the explicit `CLAUDE_CONFIG_DIR` root, or the native home.
fn owner_roots(config_dir: Option<&str>) -> Result<(PathBuf, PathBuf)> {
    match config_dir.filter(|dir| !dir.is_empty()) {
        Some(dir) if Path::new(dir).is_absolute() => {
            let root = PathBuf::from(dir);
            let config_file = root.join(".claude.json");
            Ok((root, config_file))
        }
        Some(_) => Err(incomplete("a relative CLAUDE_CONFIG_DIR")),
        None => {
            let home = owner_home().ok_or_else(|| incomplete("the native home directory"))?;
            Ok((home.join(".claude"), home.join(".claude.json")))
        }
    }
}

/// Refuse the start when an owner Swarm entry is reachable under `inherit`.
/// Names the entry and its source kind; paths stay out of the message.
pub fn refuse_owner_mcp_sources(
    workspace: &Path,
    config_dir: Option<&str>,
    connectors: Option<&str>,
    controller_executable: &Path,
    cloud_mcp_hostname: Option<&str>,
) -> Result<()> {
    let (root, config_file) = owner_roots(config_dir)?;
    refuse_owner_entries(
        workspace,
        &root,
        &config_file,
        controller_executable,
        cloud_mcp_hostname,
    )?;
    refuse_unscanned_sources(&root, connectors)
}

fn refuse_owner_entries(
    workspace: &Path,
    root: &Path,
    config_file: &Path,
    controller_executable: &Path,
    cloud_mcp_hostname: Option<&str>,
) -> Result<()> {
    let entries = scan_owner_mcp_sources(workspace, root, config_file)?;
    if let Some(hit) = entries.iter().find(|entry| {
        eliot_core::is_owner_swarm_server(
            entry.command.as_deref(),
            entry.args.as_deref(),
            entry.url.as_deref(),
            controller_executable.to_str(),
            cloud_mcp_hostname,
        )
    }) {
        return Err(shared_scan::refusal_error(
            "Claude inherit MCP keeps the owner Swarm MCP server",
            &hit.name,
            hit.source,
        ));
    }
    Ok(())
}

fn incomplete(source: &str) -> eliot_core::Error {
    eliot_core::Error::new(
        ErrorCode::ProfileError,
        format!("Claude cannot verify inherit MCP sources: {source}; use minimal MCP"),
    )
}

fn refuse_unscanned_sources(root: &Path, connectors: Option<&str>) -> Result<()> {
    // The native client fetches connector endpoints itself. Require the
    // documented launch-environment opt-out rather than contacting them to
    // discover what would have loaded.
    if connectors != Some("false") {
        return Err(incomplete(
            "claude.ai connectors are not explicitly disabled",
        ));
    }
    for (path, source) in [
        (
            root.join("plugins/installed_plugins.json"),
            "installed plugins",
        ),
        (root.join("remote-settings.json"), "cached managed settings"),
    ] {
        if path.try_exists().map_err(|_| incomplete(source))? {
            return Err(incomplete(source));
        }
    }
    if system_managed_settings_present()? {
        return Err(incomplete("system managed settings"));
    }
    Ok(())
}

fn system_managed_settings_present() -> Result<bool> {
    let managed = if cfg!(windows) {
        Path::new(r"C:\Program Files\ClaudeCode")
    } else if cfg!(target_os = "macos") {
        Path::new("/Library/Application Support/ClaudeCode")
    } else {
        Path::new("/etc/claude-code")
    };
    for name in [
        "managed-mcp.json",
        "managed-settings.json",
        "managed-settings.d",
    ] {
        if managed
            .join(name)
            .try_exists()
            .map_err(|_| incomplete("system managed settings"))?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Retain the native stdio representation when settings may redirect the
/// request or select allowed MCP servers by command/URL.
pub(crate) fn agent_http_allowed(workspace: &Path, config_dir: Option<&str>) -> bool {
    if !matches!(system_managed_settings_present(), Ok(false)) {
        return false;
    }
    let root = match config_dir {
        Some(path) if Path::new(path).is_absolute() => PathBuf::from(path),
        None => match owner_home() {
            Some(home) => home.join(".claude"),
            None => return false,
        },
        _ => return false,
    };
    if !matches!(root.join("remote-settings.json").try_exists(), Ok(false)) {
        return false;
    }
    let project = workspace
        .ancestors()
        .find(|directory| directory.join(".git").exists())
        .unwrap_or(workspace);
    [
        root.join("settings.json"),
        project.join(".claude/settings.json"),
        project.join(".claude/settings.local.json"),
        workspace.join(".claude/settings.json"),
        workspace.join(".claude/settings.local.json"),
    ]
    .into_iter()
    .all(|path| {
        match shared_scan::read_jsonc_document(&path, "Claude MCP settings", MAX_OWNER_SCAN_BYTES) {
            Ok(None) => true,
            Ok(Some(settings)) => {
                ![
                    "allowedMcpServers",
                    "deniedMcpServers",
                    "allowManagedMcpServersOnly",
                    "managedMcpServers",
                ]
                .iter()
                .any(|key| settings.get(*key).is_some())
                    && settings.get("env").is_none_or(|env| {
                        env.as_object().is_some_and(|env| {
                            !env.keys().any(|key| {
                                [
                                    "HTTP_PROXY",
                                    "HTTPS_PROXY",
                                    "ALL_PROXY",
                                    "CLAUDE_CONFIG_DIR",
                                ]
                                .iter()
                                .any(|name| key.eq_ignore_ascii_case(name))
                            })
                        })
                    })
            }
            Err(_) => false,
        }
    })
}

/// Read the machine-managed user config under `minimal` without buffering
/// the native state caches beside the MCP tables: only `mcpServers` and
/// `projects` stream out, so a state file past the document bound still
/// resolves. Strict JSON; the inherit path and settings files stay on the
/// JSONC-tolerant read. Labels match that path entry for entry.
fn collect_minimal_user_config(
    entries: &mut Vec<(String, Value, &'static str)>,
    config_file: &Path,
    workspace: &Path,
    repository: &Path,
) -> Result<()> {
    let label = "Claude owner MCP source user config";
    let Some(tables) =
        shared_scan::read_json_tables(config_file, label, &["mcpServers", "projects"])?
    else {
        return Ok(());
    };
    let document = Value::Object(tables);
    collect_table_entries(entries, &document, "user config", label)?;
    if let Some(projects) = shared_scan::table_object(document.get("projects"), label)? {
        for (project, document) in projects {
            let project = Path::new(project);
            if same_project_scope(project, workspace) || same_project_scope(project, repository) {
                collect_table_entries(entries, document, "workspace local config", label)?;
            }
        }
    }
    shared_scan::ensure_total_entries(
        entries.len(),
        MAX_OWNER_SERVERS,
        "Claude owner MCP sources exceed their bound",
    )
}

/// Read bounded source data without invoking the CLI or contacting servers.
/// Under `minimal` the inherit-only gates stay off: `--strict-mcp-config`
/// admits nothing outside the per-run file, so enabled plugins, managed
/// settings and environment redirects cannot reach the worker.
fn collect_source(
    entries: &mut Vec<(String, Value, &'static str)>,
    path: &Path,
    source: &'static str,
    project_scope: Option<(&Path, &Path)>,
    minimal: bool,
) -> Result<()> {
    let label = format!("Claude owner MCP source {source}");
    let Some(document) = shared_scan::read_jsonc_document(path, &label, MAX_OWNER_SCAN_BYTES)?
    else {
        return Ok(());
    };
    if !minimal
        && (document.get("enabledPlugins").is_some_and(|plugins| {
            plugins.as_object().is_none_or(|plugins| {
                plugins
                    .values()
                    .any(|enabled| enabled.as_bool() != Some(false))
            })
        }) || document.get("managedMcpServers").is_some()
            || document
                .get("env")
                .and_then(Value::as_object)
                .is_some_and(|env| {
                    env.keys().any(|key| {
                        key.eq_ignore_ascii_case("CLAUDE_CONFIG_DIR")
                            || key.eq_ignore_ascii_case("ENABLE_CLAUDEAI_MCP_SERVERS")
                    })
                }))
    {
        return Err(incomplete(source));
    }

    collect_table_entries(entries, &document, source, &label)?;
    if let Some((workspace, repository)) = project_scope
        && let Some(projects) = shared_scan::table_object(document.get("projects"), &label)?
    {
        for (project, document) in projects {
            let project = Path::new(project);
            if same_project_scope(project, workspace) || same_project_scope(project, repository) {
                collect_table_entries(entries, document, "workspace local config", &label)?;
            }
        }
    }
    shared_scan::ensure_total_entries(
        entries.len(),
        MAX_OWNER_SERVERS,
        "Claude owner MCP sources exceed their bound",
    )
}

/// Copy the `mcpServers` table of one owner source document. Absent or null
/// tables contribute nothing; a non-object table fails closed. Non-object
/// entries are kept for the caller's own verdict: the inherit projection
/// skips them like before, while an explicitly allowed name fails closed.
fn collect_table_entries(
    entries: &mut Vec<(String, Value, &'static str)>,
    document: &Value,
    source: &'static str,
    label: &str,
) -> Result<()> {
    let Some(table) = shared_scan::table_object(document.get("mcpServers"), label)? else {
        return Ok(());
    };
    shared_scan::ensure_total_entries(
        table.len(),
        MAX_OWNER_SERVERS,
        "Claude owner MCP source exceeds its bound",
    )?;
    for (name, entry) in table {
        entries.push((name.clone(), entry.clone(), source));
    }
    shared_scan::ensure_total_entries(
        entries.len(),
        MAX_OWNER_SERVERS,
        "Claude owner MCP sources exceed their bound",
    )
}

/// Allow-listed owner MCP servers for the per-run `--mcp-config` file,
/// plus the literal values hoisted into the worker environment. Literals
/// leave the file as `${VAR}` references, which the native client expands
/// from its own environment in `command`, `args`, `env`, `url` and
/// `headers`; strings the owner wrote with `${VAR}` references stay
/// verbatim, mixed with their literal text.
#[derive(Default)]
pub(crate) struct AllowedMcp {
    pub servers: JsonMap<String, Value>,
    pub environment: Vec<(String, String)>,
    /// Hoisted values whose own label is secret: redaction scope for native
    /// output, not a second copy. The worker environment keeps every
    /// hoisted value.
    pub secrets: Vec<String>,
}

/// Resolve an explicit `mcp_allow` list against the user-level owner Claude
/// MCP sources: the named entries for the per-run `--mcp-config` file under
/// `--strict-mcp-config`. The frozen allow list already passed
/// `validate_allow_list`, so reserved Swarm names cannot arrive here. A name
/// the owner has not configured fails closed with the same refusal as the
/// other selective-inclusion harnesses; an allow-listed owner Swarm
/// identity fails closed instead of reaching the worker. Messages carry no
/// `Claude` prefix: the start plan adds it. Names stay out of
/// transport-bearing messages; paths stay out entirely.
pub(crate) fn allowed_owner_mcp_servers(
    workspace: &Path,
    config_dir: Option<&str>,
    allow: &[String],
    controller_executable: Option<&str>,
    cloud_mcp_hostname: Option<&str>,
) -> Result<AllowedMcp> {
    let (root, config_file) = owner_roots(config_dir)?;
    let raw = raw_owner_mcp_sources(workspace, &root, &config_file, true)?;
    let mut selected = AllowedMcp::default();
    for name in allow {
        let mut matches = raw
            .iter()
            .filter(|(candidate, _, _)| candidate == name)
            .map(|(_, entry, _)| entry);
        let Some(first) = matches.next() else {
            return Err(eliot_core::Error::new(
                eliot_core::ErrorCode::ProfileError,
                "mcp_allow names an unavailable server",
            ));
        };
        if matches.any(|entry| entry != first) {
            return Err(eliot_core::Error::new(
                eliot_core::ErrorCode::ProfileError,
                format!("mcp_allow server {name:?} is defined differently in more than one source"),
            ));
        }
        let object = first.as_object().ok_or_else(|| {
            eliot_core::Error::new(
                eliot_core::ErrorCode::ProfileError,
                format!("mcp_allow server {name:?} is not an MCP entry object"),
            )
        })?;
        let (command, args) =
            shared_scan::project_string_command_args(object.get("command"), object.get("args"));
        if eliot_core::is_owner_swarm_server(
            command.as_deref(),
            args.as_deref(),
            object.get("url").and_then(Value::as_str),
            controller_executable,
            cloud_mcp_hostname,
        ) {
            return Err(eliot_core::Error::new(
                eliot_core::ErrorCode::ProfileError,
                format!("mcp_allow cannot include the owner Swarm MCP server {name:?}"),
            ));
        }
        let entry = hoist_entry_literals(name, object, &mut selected)?;
        selected.servers.insert(name.clone(), entry);
    }
    Ok(selected)
}

/// Copy an allow-listed owner entry for the per-run file: every literal
/// string in `env`, `headers`, `url` and `args` moves into the worker
/// environment under a generated name, and the file keeps the `${VAR}`
/// reference the native client expands. `command` stays literal: it is an
/// executable path. Strings that already hold an owner `${VAR}` reference
/// pass through untouched, so the client's own indirection keeps working;
/// a string mixed from a reference and more literal text stays verbatim
/// for the same reason.
fn hoist_entry_literals(
    server: &str,
    object: &serde_json::Map<String, Value>,
    selected: &mut AllowedMcp,
) -> Result<Value> {
    let mut hoisted = serde_json::Map::with_capacity(object.len());
    for (field, value) in object {
        if field.eq_ignore_ascii_case("env") || field.eq_ignore_ascii_case("headers") {
            if let Some(table) = value.as_object() {
                let mut kept = serde_json::Map::with_capacity(table.len());
                for (key, value) in table {
                    let label = key.replace('-', "_");
                    kept.insert(
                        key.clone(),
                        hoist_string(server, value, Some(&label), selected)?,
                    );
                }
                hoisted.insert(field.clone(), Value::Object(kept));
            } else {
                hoisted.insert(field.clone(), value.clone());
            }
        } else if field.eq_ignore_ascii_case("args") {
            hoisted.insert(field.clone(), hoist_args(server, value, selected)?);
        } else if field.eq_ignore_ascii_case("url") {
            hoisted.insert(field.clone(), hoist_string(server, value, None, selected)?);
        } else {
            hoisted.insert(field.clone(), value.clone());
        }
    }
    Ok(Value::Object(hoisted))
}

/// Copy an allow-listed owner argument vector for the per-run file. A flag
/// keeps its literal shape: a `--flag value` pair hoists the value, and a
/// `--flag=value` pair hoists the part after `=`. The value registers for
/// redaction only when the flag's own label is secret; anything else rides
/// the worker environment without it.
fn hoist_args(server: &str, value: &Value, selected: &mut AllowedMcp) -> Result<Value> {
    let Some(args) = value.as_array() else {
        return Ok(value.clone());
    };
    let mut kept = Vec::with_capacity(args.len());
    let mut flag: Option<String> = None;
    for value in args {
        let Some(text) = value.as_str() else {
            kept.push(value.clone());
            flag = None;
            continue;
        };
        if text.contains("${") {
            kept.push(value.clone());
            flag = None;
            continue;
        }
        if text.starts_with('-') {
            match text.split_once('=') {
                Some((head, tail)) if !tail.is_empty() => {
                    let label = head.replace('-', "_");
                    kept.push(Value::String(format!(
                        "{head}={}",
                        hoist_reference(server, tail, Some(&label), selected)?
                    )));
                    flag = None;
                }
                _ => {
                    kept.push(value.clone());
                    flag = Some(text.to_owned());
                }
            }
            continue;
        }
        if let Some(head) = flag.take() {
            let label = head.replace('-', "_");
            kept.push(hoist_string(server, value, Some(&label), selected)?);
        } else {
            kept.push(hoist_string(server, value, None, selected)?);
        }
    }
    Ok(Value::Array(kept))
}

/// Move one entry string into the worker environment, or keep it when it
/// is not a plain literal. Non-strings stay verbatim; owner `${VAR}`
/// references stay verbatim; a NUL byte fails closed, naming the server
/// without echoing the value, since the worker environment cannot carry it.
/// A secret-labeled value also registers for redaction; anything else rides
/// without it. Values under 8 bytes never register: short fillers must not
/// match ordinary native output.
fn hoist_string(
    server: &str,
    value: &Value,
    label: Option<&str>,
    selected: &mut AllowedMcp,
) -> Result<Value> {
    let Some(text) = value.as_str() else {
        return Ok(value.clone());
    };
    if text.contains("${") {
        return Ok(value.clone());
    }
    if text.contains('\0') {
        return Err(eliot_core::Error::new(
            eliot_core::ErrorCode::ProfileError,
            format!(
                "mcp_allow server {server:?} carries a value the worker environment cannot carry"
            ),
        ));
    }
    let name = format!("ELIOT_CLAUDE_MCP_ALLOW_{}", selected.environment.len());
    selected.environment.push((name.clone(), text.to_owned()));
    if label.is_some_and(|label| text.len() >= 8 && is_secret_name(label)) {
        selected.secrets.push(text.to_owned());
    }
    Ok(Value::String(format!("${{{name}}}")))
}

/// Move one `flag=value` tail into the worker environment and render its
/// reference: `--flag=${VAR}` keeps the flag's literal shape. Owner `${VAR}`
/// tails and NUL bytes follow the same rule as whole strings.
fn hoist_reference(
    server: &str,
    tail: &str,
    label: Option<&str>,
    selected: &mut AllowedMcp,
) -> Result<String> {
    if tail.contains("${") {
        return Ok(tail.to_owned());
    }
    if tail.contains('\0') {
        return Err(eliot_core::Error::new(
            eliot_core::ErrorCode::ProfileError,
            format!(
                "mcp_allow server {server:?} carries a value the worker environment cannot carry"
            ),
        ));
    }
    let name = format!("ELIOT_CLAUDE_MCP_ALLOW_{}", selected.environment.len());
    selected.environment.push((name.clone(), tail.to_owned()));
    if label.is_some_and(|label| tail.len() >= 8 && is_secret_name(label)) {
        selected.secrets.push(tail.to_owned());
    }
    Ok(format!("${{{name}}}"))
}

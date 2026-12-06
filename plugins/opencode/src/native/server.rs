//! Owned per-Agent `opencode serve` lifecycle.
//!
//! One server per Agent generation, on loopback, under the existing process
//! custody: the plugin process runs inside the generation's Windows Job, so
//! the server child (spawned directly, never through a `.cmd` wrapper) and
//! anything it spawns die with the generation. The server uses a generated
//! config and, for native login, OpenCode's default database.
//! Authentication is a generated per-generation `OPENCODE_PASSWORD`;
//! a preset password also suppresses the `server password` stdout line.
//! The child inherits the daemon-allowlisted plugin environment plus the
//! shared target environment, exactly like the Codex/Muse stdio servers
//! (`native_stdio.rs`): there is no third allowlist here.
//!
//! Store layout: the generated `opencode.jsonc` is per generation (under the
//! plugin instance directory), and `XDG_DATA_HOME` is per Agent. Sessions
//! using an environment credential or local provider keep their per-Agent
//! database. Sessions using native login share the Owner's OpenCode database.
//! The retained scope binds both the
//! Agent and the database choice for exact resume and archive.

use eliot_core::ErrorCode;
use std::{
    collections::HashMap,
    ffi::OsString,
    path::{Path, PathBuf},
    time::Duration,
};

use crate::local_provider::LocalProvider;
use eliot_core::{Error, FailureOrigin, Result, SecretPolicy};
use eliot_plugin::{
    StderrCapture,
    retry::{NATIVE_READINESS_BUDGET, Retry, RetryFact, RetryOperation, poll_idempotent},
    session::paths_equal,
    skill, spawn_stderr, spawn_stderr_with_line_signal,
};
use tokio::{
    net::TcpListener,
    process::Child,
    sync::oneshot,
    time::{Instant, timeout_at},
};

use crate::native::{
    client::{OpenCodeHttp, server_native_directory},
    login::SessionStore,
    models::ReaderContext,
};

/// Embedded vendor-native context-hook producer shim. Written verbatim into
/// the isolated per-Agent config root's auto-discovered `opencode/plugins/`
/// directory before `serve` starts, so the existing per-Agent server loads
/// it with no `plugins` config entry (the loader skips configured
/// single-file paths). The shim opens no listener and calls no Eliot
/// endpoint: Rust reaches it over the existing authenticated HTTP transport
/// as RPC `eliot-context`. Original code against the installed OpenCode
/// 2.0.32 `@opencode/plugin` Promise API; no vendor source copied and no
/// dependency installed.
const ELIOT_CONTEXT_PLUGIN: &str = include_str!("eliot-context.ts");
const ELIOT_CONTEXT_PLUGIN_FILE: &str = "eliot-context.ts";

/// Set the Windows local shell in the same native config layer as an inline
/// override. A typed local provider still discards caller config overrides.
#[cfg(windows)]
fn windows_shell_environment(
    environment: &[(OsString, OsString)],
    local_provider: bool,
) -> Result<(OsString, String)> {
    use eliot_plugin::native_cli::unique_environment_value;

    let path = unique_environment_value(environment, "PATH").unwrap_or_default();
    let (executable, path) = eliot_plugin::install::windows_powershell(path)?;
    let existing = (!local_provider)
        .then(|| unique_environment_value(environment, "OPENCODE_CONFIG_CONTENT"))
        .flatten()
        .filter(|value| !value.is_empty());
    let executable = executable.to_str().ok_or_else(|| {
        Error::new(
            ErrorCode::ProfileError,
            "OpenCode Windows shell path is not UTF-8",
        )
    })?;
    let value = serde_json::Value::String(executable.to_owned()).to_string();
    let config = match existing {
        Some(config) => config
            .to_str()
            .and_then(|text| inline_shell_config(text, &value)),
        None => Some(format!("{{\"shell\":{value}}}")),
    }
    .ok_or_else(|| {
        Error::new(
            ErrorCode::ProfileError,
            "OpenCode inline config must be a JSON object to select the Windows shell",
        )
    })?;
    Ok((path, config))
}

/// Edit only the top-level shell value. OpenCode permission objects are
/// ordered rules, so a map round trip could change which rule wins.
#[cfg(windows)]
fn inline_shell_config(text: &str, shell: &str) -> Option<String> {
    use serde::de::IgnoredAny;

    let json = mask_jsonc_trivia(text.as_bytes())?;
    let json = std::str::from_utf8(&json).ok()?.trim_ascii_end();
    serde_json::from_str::<IgnoredAny>(json).ok()?;
    let object = json.trim_ascii_start();
    let open = json.len() - object.len();
    let close = json.len().checked_sub(1)?;
    let mut fields = object
        .strip_prefix('{')?
        .strip_suffix('}')?
        .trim_ascii_start();
    let has_fields = !fields.is_empty();
    let mut shell_values = Vec::new();
    while !fields.is_empty() {
        let mut key = serde_json::Deserializer::from_str(fields).into_iter::<String>();
        let name = key.next()?.ok()?;
        let value = fields[key.byte_offset()..]
            .trim_ascii_start()
            .strip_prefix(':')?
            .trim_ascii_start();
        let mut value_stream = serde_json::Deserializer::from_str(value).into_iter::<IgnoredAny>();
        value_stream.next()?.ok()?;
        let consumed = value_stream.byte_offset();
        if name == "shell" {
            let start = close - value.len();
            shell_values.push(start..start + consumed);
        }
        fields = value[consumed..].trim_ascii_start();
        if !fields.is_empty() {
            fields = fields.strip_prefix(',')?.trim_ascii_start();
        }
    }

    let mut config = text.to_owned();
    if shell_values.is_empty() {
        let comma = if has_fields { "," } else { "" };
        config.insert_str(open + 1, &format!("\"shell\":{shell}{comma}"));
    } else {
        for range in shell_values.into_iter().rev() {
            config.replace_range(range, shell);
        }
    }
    Some(config)
}

/// Mask JSONC comments and trailing commas for Serde. Every byte position
/// still refers to the original source.
#[cfg(windows)]
fn mask_jsonc_trivia(source: &[u8]) -> Option<Vec<u8>> {
    let mut json = source.to_vec();
    let mut offset = 0;
    let mut comma = None;
    while offset < source.len() {
        let tail = &source[offset..];
        match tail {
            [b'/', b'/', rest @ ..] => {
                let len = rest
                    .iter()
                    .position(|byte| matches!(byte, b'\r' | b'\n'))
                    .unwrap_or(rest.len());
                json[offset..offset + len + 2].fill(b' ');
                offset += len + 2;
            }
            [b'/', b'*', rest @ ..] => {
                let len = rest.windows(2).position(|pair| pair == b"*/")? + 4;
                json[offset..offset + len].fill(b' ');
                offset += len;
            }
            [b'"', ..] => {
                let mut string =
                    serde_json::Deserializer::from_slice(tail).into_iter::<serde::de::IgnoredAny>();
                string.next()?.ok()?;
                offset += string.byte_offset();
                comma = None;
            }
            [byte, ..] => {
                match byte {
                    b',' => comma = Some(offset),
                    b'}' | b']' => {
                        if let Some(comma) = comma.take() {
                            json[comma] = b' ';
                        }
                    }
                    b' ' | b'\t' | b'\r' | b'\n' => {}
                    _ => comma = None,
                }
                offset += 1;
            }
            [] => break,
        }
    }
    Some(json)
}

/// Use the frozen allowlist independently of the assembled environment.
pub(crate) fn validate_local_provider(
    provider: &LocalProvider,
    frozen_pass_env: Option<&serde_json::Value>,
) -> Result<()> {
    let pass_env: Vec<String> = frozen_pass_env
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .map_err(|_| {
            Error::new(
                ErrorCode::ProfileError,
                "OpenCode retained pass_env must be an array of names",
            )
        })?
        .unwrap_or_default();
    crate::local_provider::validate(provider, &pass_env)
        .map_err(|message| Error::new(ErrorCode::ProfileError, message))
}

pub(crate) fn validate_local_provider_environment(
    provider: &LocalProvider,
    frozen_pass_env: Option<&serde_json::Value>,
    environment: &[(OsString, OsString)],
) -> Result<()> {
    validate_local_provider(provider, frozen_pass_env)?;
    if let Some(name) = provider.api_key_env.as_deref() {
        let value = environment
            .iter()
            .find_map(|(key, value)| {
                let key = key.to_str()?;
                (key == name || (cfg!(windows) && key.eq_ignore_ascii_case(name))).then_some(value)
            })
            .and_then(|value| value.to_str());
        // OpenCode substitutes env values into JSON text before parsing,
        // then looks for file references in the result.
        if !value.is_some_and(|text| {
            !text.trim().is_empty()
                && !text.contains(['"', '\\', '{', '}'])
                && !text.chars().any(char::is_control)
        }) {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode local provider requires a non-empty API key safe for native config substitution",
            ));
        }
    }
    Ok(())
}

/// Name of the Agent-scoped swarm MCP server in the per-Agent config.
/// Fixed per generation: the config document itself is per generation, so
/// no ULID suffix is needed (unlike the Codex per-run override name).
pub const SWARM_MCP_SERVER_NAME: &str = eliot_plugin::native_cli::WORKER_SWARM_MCP_SERVER_NAME;

/// The generated per-Agent config: the frozen profile model when one was
/// requested, otherwise no `model` key so the configured native default
/// applies. The Agent-scoped swarm MCP server (below). On the cloud path there are no
/// providers or credentials in this document: OpenCode resolves login from
/// the selected native store and provider environment. On the
/// local-provider path the typed provider renders the installed
/// native schema (`providers`, `package`, `settings`, model limits)
/// with `{env:NAME}` references only, so key values stay runtime-only;
/// no-auth mode carries no `apiKey` key at all, never an empty string.
/// A fragment profile always carries an explicit model: absent model with a
/// fragment is a profile error raised by the caller, never rendered here.
///
/// `swarm_executable` and `swarm_data_dir` are the absolute active Swarm
/// executable and the Agent's owned Eliot data root for stdio. Shared HTTP
/// references `{env:ELIOT_AGENT_TOKEN}` in config and uses the credential
/// already supplied to the server environment by the frozen profile policy.
/// The stdio shape was verified against
/// the installed 2.2.7 server: `mcp add` writes
/// `mcp.servers.<name> = {type: "local", command: [...], environment?}`,
/// and `GET /api/config` echoes the document while `GET /api/mcp`
/// (`mcp.list`) reports the servers with connection status.
/// Per-generation native-subagent config mapping for the installed
/// OpenCode server (verified on 2.2.7: `opencode --version` reports v2.2.7
/// and the agent docs allow per-agent `tools`/`permission` control with
/// `task` as the subagent tool): `deny` sets the isolated per-Agent config
/// `permission.task` to `deny`; `allow` omits the key and preserves today's
/// behavior. This config layer alone cannot enforce `deny`: the server
/// loads project configuration after the global layer with last-match-wins
/// evaluation, so a project `subagent` allow would beat it. The launch path
/// therefore also stores a per-session `subagent` deny ruleset on the
/// session itself (merged after every agent/project rule and verified by
/// readback on create and resume); that session layer is authoritative and
/// this config entry is only a second layer.
fn native_subagents_permission(native_subagents: Option<&str>) -> Option<serde_json::Value> {
    if native_subagents != Some("allow") {
        Some(serde_json::json!({"task": "deny"}))
    } else {
        None
    }
}

#[derive(Clone)]
pub(crate) struct RemoteAgentMcp {
    pub url: String,
    pub agent_id: String,
    pub generation: i64,
}

impl RemoteAgentMcp {
    pub const TOKEN_REFERENCE: &str = "{env:ELIOT_AGENT_TOKEN}";

    pub fn headers(&self, bearer: &str) -> HashMap<String, String> {
        HashMap::from([
            ("x-eliot-agent-id".into(), self.agent_id.clone()),
            (
                "x-eliot-agent-generation".into(),
                self.generation.to_string(),
            ),
            ("Authorization".into(), format!("Bearer {bearer}")),
        ])
    }
}

struct AgentConfigInput<'a> {
    model: Option<&'a str>,
    fragment: Option<&'a LocalProvider>,
    swarm_executable: &'a str,
    swarm_data_dir: &'a str,
    swarm_environment: &'a [(OsString, OsString)],
    native_subagents: Option<&'a str>,
    remote_mcp: Option<&'a RemoteAgentMcp>,
    goal_audit_read_only: bool,
    task_scope: bool,
}

fn agent_config_json(input: AgentConfigInput<'_>) -> String {
    let AgentConfigInput {
        model,
        fragment,
        swarm_executable,
        swarm_data_dir,
        swarm_environment,
        native_subagents,
        remote_mcp,
        goal_audit_read_only,
        task_scope,
    } = input;
    let mut servers = serde_json::Map::new();
    let managed = if let Some(remote) = remote_mcp {
        serde_json::json!({
            "type": "remote", "url": remote.url, "oauth": false,
            "headers": remote.headers(RemoteAgentMcp::TOKEN_REFERENCE),
        })
    } else {
        let environment = swarm_environment
            .iter()
            .map(|(name, value)| {
                (
                    name.to_string_lossy().into_owned(),
                    serde_json::Value::String(value.to_string_lossy().into_owned()),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        let mut command = vec![swarm_executable.to_owned()];
        command.extend(managed_mcp_args(swarm_data_dir, task_scope));
        serde_json::json!({
            "type": "local",
            "command": command,
            "environment": environment,
        })
    };
    let mut document = provider_config(model, fragment);
    if !goal_audit_read_only {
        servers.insert(SWARM_MCP_SERVER_NAME.to_owned(), managed);
        let mcp = serde_json::Value::Object({
            let mut mcp = serde_json::Map::new();
            mcp.insert("servers".to_owned(), serde_json::Value::Object(servers));
            mcp
        });
        document["mcp"] = mcp;
    }
    if let Some(permission) = native_subagents_permission(native_subagents) {
        document["permission"] = permission;
    }
    document.to_string()
}

pub(crate) fn managed_mcp_args(data_dir: &str, task_scope: bool) -> [String; 4] {
    let mut args = eliot_plugin::native_cli::worker_swarm_mcp_args(data_dir);
    if task_scope {
        args[3] = "--require-attempt".to_owned();
    }
    args
}

pub(crate) fn provider_config(
    model: Option<&str>,
    fragment: Option<&LocalProvider>,
) -> serde_json::Value {
    let mut document = match fragment {
        None => serde_json::json!({
            "$schema": "https://opencode.ai/config.json",
        }),
        Some(fragment) => serde_json::json!({
            "$schema": "https://opencode.ai/config.json",
            "providers": (typed_provider_json(fragment)),
        }),
    };
    if let Some(model) = model {
        document["model"] = serde_json::Value::String(model.to_owned());
    }
    document
}

fn typed_provider_json(provider: &LocalProvider) -> serde_json::Value {
    let mut models = serde_json::Map::new();
    for model in &provider.models {
        let mut entry = serde_json::Map::new();
        entry.insert(
            "name".to_owned(),
            serde_json::Value::String(model.id.clone()),
        );
        let mut limit = serde_json::Map::new();
        if let Some(context) = model.context_limit {
            limit.insert("context".to_owned(), serde_json::json!(context));
        }
        if let Some(output) = model.output_limit {
            limit.insert("output".to_owned(), serde_json::json!(output));
        }
        if !limit.is_empty() {
            entry.insert("limit".to_owned(), serde_json::Value::Object(limit));
        }
        models.insert(model.id.clone(), serde_json::Value::Object(entry));
    }
    let mut settings = serde_json::Map::new();
    settings.insert(
        "baseURL".to_owned(),
        serde_json::Value::String(provider.base_url.clone()),
    );
    if let Some(name) = provider.api_key_env.as_deref() {
        settings.insert(
            "apiKey".to_owned(),
            serde_json::Value::String(format!("{{env:{name}}}")),
        );
    }
    serde_json::json!({
        provider.id.clone(): {
            "package": provider.package.clone(),
            "settings": settings,
            "models": models,
        }
    })
}

pub struct ServerLaunch {
    pub program: OsString,
    pub workspace: PathBuf,
    pub instance_dir: PathBuf,
    pub store_root: PathBuf,
    pub agent_id: String,
    pub retained_scope: Option<String>,
    pub environment: Vec<(OsString, OsString)>,
    pub model: Option<String>,
    pub local_provider: Option<LocalProvider>,
    pub owner_rules: Option<String>,
    pub frozen_pass_env: Option<serde_json::Value>,
    /// Active Swarm executable for the Agent-scoped MCP server command.
    /// Absolute; start admission resolves it from the running executable.
    pub swarm_executable: PathBuf,
    /// The Agent's owned Eliot data root for the MCP `--data-dir` argument.
    /// Absolute; start admission resolves it from the launch environment.
    pub swarm_data_dir: PathBuf,
    /// Scoped Agent identity passed only to the managed MCP child.
    pub swarm_environment: Vec<(OsString, OsString)>,
    pub(crate) remote_mcp: Option<RemoteAgentMcp>,
    /// Frozen native-subagent switch (`allow` or `deny`): `deny` keeps the
    /// `task` deny in the isolated per-Agent config as a second layer next
    /// to the authoritative per-session `subagent` deny ruleset.
    pub native_subagents: Option<String>,
    /// One-off frozen Goal audit mode: do not configure the internal Agent MCP.
    pub goal_audit_read_only: bool,
    pub task_scope: bool,
}

/// Launch of a short-lived archive reader server: the same owned `serve`
/// lifecycle on the exact retained per-Agent store, with a minimal
/// per-reader config (no model turn, no inference, no MCP server, no
/// context-hook plugin, no skill copy).
pub struct ArchiveServerLaunch {
    pub program: OsString,
    pub workspace: PathBuf,
    pub instance_dir: PathBuf,
    pub store_root: PathBuf,
    pub agent_id: String,
    pub native_scope: String,
    pub environment: Vec<(OsString, OsString)>,
}

/// A running owned server: its child, HTTP client, and addresses.
pub struct OwnedServer {
    child: Child,
    stdout: Option<StderrCapture>,
    stderr: Option<StderrCapture>,
    diagnostic_policy: std::sync::Arc<SecretPolicy>,
    http: OpenCodeHttp,
    config_dir: PathBuf,
    native_scope: String,
}

impl OwnedServer {
    /// Await the owned server handle, never infer death from the SSE source.
    pub async fn wait_for_process_exit(&mut self) {
        if self.child.wait().await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// Prepare the isolated store, spawn its server and prove readiness.
    /// The generation Job retains the process if any later phase fails.
    pub async fn spawn(
        launch: ServerLaunch,
        secrets: &[String],
        envelope: Instant,
        native_pid: &mut Option<u32>,
    ) -> Result<Self> {
        let prepare_timing = super::startup::Step::new("config_environment");
        // OpenCode keeps plugin and session contexts per directory. Use the
        // same server-native spelling for cwd, session location, and HTTP
        // directory headers so a Windows verbatim alias cannot split routing.
        let native_directory = server_native_directory(&launch.workspace).map_err(|_| {
            Error::new(
                ErrorCode::NativeSpawn,
                "OpenCode workspace directory could not be canonicalized",
            )
        })?;
        let config_root = launch.instance_dir.join("config");
        let config_dir = config_root.join("opencode");
        let data_dir = stable_store_dir(&launch.store_root, &launch.agent_id)?;
        let retained = launch
            .retained_scope
            .as_deref()
            .map(|scope| SessionStore::retained(scope, &data_dir))
            .transpose()?;
        let local_provider = launch.local_provider.is_some();
        #[cfg(windows)]
        let (shell_path, shell_config) =
            windows_shell_environment(&launch.environment, local_provider)?;
        let store = retained.unwrap_or_else(|| {
            if local_provider {
                SessionStore::Isolated
            } else {
                SessionStore::fresh(launch.frozen_pass_env.as_ref())
            }
        });
        if local_provider && store != SessionStore::Isolated {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "OpenCode local provider requires the original local provider store",
            ));
        }
        let database = store.legacy_database(&launch.store_root)?;
        let context = ReaderContext {
            workspace: &native_directory,
            environment: &launch.environment,
            config_home: Some(&config_root),
            data_home: store.data_home(&data_dir),
            database: database.as_deref(),
            local_provider,
        };
        std::fs::create_dir_all(&config_dir).map_err(|error| {
            Error::new(
                ErrorCode::NativeSpawn,
                format!("OpenCode per-Agent config directory could not be created: {error}"),
            )
        })?;
        std::fs::create_dir_all(&data_dir).map_err(|error| {
            Error::new(
                ErrorCode::NativeSpawn,
                format!("OpenCode per-Agent data directory could not be created: {error}"),
            )
        })?;
        let config_path = config_dir.join("opencode.jsonc");
        if !launch.goal_audit_read_only
            && let Some(rules) = &launch.owner_rules
        {
            // OpenCode v2 loads AGENTS.md from its effective global config
            // directory. XDG_CONFIG_HOME below binds it to this instance.
            std::fs::write(config_dir.join("AGENTS.md"), rules).map_err(|_| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    "OpenCode could not write the private owner rules file",
                )
            })?;
        }
        if launch.local_provider.is_some() && launch.model.is_none() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode provider fragment requires an explicit model with the fragment provider segment",
            ));
        }
        // Refuse a retained fragment that fails the shared strict allowlist
        // BEFORE any isolated-config write below: a literal credential or
        // unadmitted key must never reach disk first.
        if let Some(fragment) = launch.local_provider.as_ref() {
            validate_local_provider_environment(
                fragment,
                launch.frozen_pass_env.as_ref(),
                &launch.environment,
            )?;
        }
        // The MCP server command carries only public arguments; absolute
        // paths are re-checked here so a malformed launch can never render
        // a relative executable or data root into the per-Agent document.
        if !launch.swarm_executable.is_absolute() || !launch.swarm_data_dir.is_absolute() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "OpenCode Agent MCP requires the absolute Swarm executable and data directory",
            ));
        }
        let swarm_executable = launch.swarm_executable.to_str().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "OpenCode Agent MCP executable path is not UTF-8",
            )
        })?;
        let swarm_data_dir = launch.swarm_data_dir.to_str().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "OpenCode Agent MCP data-root path is not UTF-8",
            )
        })?;
        std::fs::write(
            &config_path,
            agent_config_json(AgentConfigInput {
                model: launch.model.as_deref(),
                fragment: launch.local_provider.as_ref(),
                swarm_executable,
                swarm_data_dir,
                swarm_environment: &launch.swarm_environment,
                native_subagents: launch.native_subagents.as_deref(),
                remote_mcp: launch.remote_mcp.as_ref(),
                goal_audit_read_only: launch.goal_audit_read_only,
                task_scope: launch.task_scope,
            }),
        )
        .map_err(|error| {
            Error::new(
                ErrorCode::NativeSpawn,
                format!("OpenCode per-Agent config could not be written: {error}"),
            )
        })?;
        if !launch.goal_audit_read_only {
            // Vendor-native context-hook producer: one auto-discovered plugin
            // file under the isolated root, written before `serve` starts. This
            // adds nothing to `opencode.jsonc` (model/mcp/auth behavior
            // unchanged) and touches no global user file: only this directory
            // gains one file, rewritten verbatim on every start.
            let plugins_dir = config_dir.join("plugins");
            std::fs::create_dir_all(&plugins_dir).map_err(|error| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    format!("OpenCode per-Agent plugins directory could not be created: {error}"),
                )
            })?;
            std::fs::write(
                plugins_dir.join(ELIOT_CONTEXT_PLUGIN_FILE),
                ELIOT_CONTEXT_PLUGIN,
            )
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    format!("OpenCode per-Agent plugin could not be written: {error}"),
                )
            })?;
            // Bundled coordination skill: copy the daemon-materialized
            // canonical files into this isolated root's global skills
            // directory, so the per-Agent server loads `eliot-swarm` natively
            // with no project or user file touched. Rewritten verbatim on
            // every start, like the context-hook plugin above. A missing
            // canonical copy fails the start: the Agent must not start
            // believing it has no skill.
            let skill_dir = config_dir.join("skills").join(skill::SKILL_NAME);
            std::fs::create_dir_all(&skill_dir).map_err(|error| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    format!("OpenCode per-Agent skills directory could not be created: {error}"),
                )
            })?;
            for file in [skill::SKILL_FILE, skill::SKILL_REFERENCE_FILE] {
                let text = skill::read_skill_file(
                    &skill::skill_dir(&launch.swarm_data_dir).join(file),
                )
                .map_err(|_| {
                    Error::new(
                        ErrorCode::NativeSpawn,
                        "OpenCode skill source is unavailable; the daemon did not materialize it",
                    )
                })?;
                std::fs::write(skill_dir.join(file), text).map_err(|error| {
                    Error::new(
                        ErrorCode::NativeSpawn,
                        format!("OpenCode per-Agent skill could not be written: {error}"),
                    )
                    .with_where("plugin.opencode.start.spawn")
                    .with_origin(
                        FailureOrigin::Environment,
                        "isolated instance directory write failed",
                    )
                })?;
            }
        }
        drop(prepare_timing);
        let native_scope = store
            .bind_scope(
                &launch.program,
                &context,
                &data_dir,
                launch.retained_scope.as_deref(),
                envelope,
            )
            .await?;

        // Reserve a loopback port, then hand it to the server. A transient
        // bind race resolves as a spawn/readiness failure with no process
        // kept, never as a connection to a foreign listener: readiness
        // requires our password and our config document path.
        let port_timing = super::startup::Step::new("port_selection");
        let port = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    format!("OpenCode loopback port could not be reserved: {error}"),
                )
                .with_where("plugin.opencode.start.spawn")
                .with_origin(
                    FailureOrigin::Environment,
                    "loopback port reservation failed",
                )
            })?
            .local_addr()
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    format!("OpenCode loopback port could not be read: {error}"),
                )
                .with_where("plugin.opencode.start.spawn")
                .with_origin(FailureOrigin::Environment, "loopback port readback failed")
            })?
            .port();
        drop(port_timing);
        let spawn_timing = super::startup::Step::new("serve_spawn");
        let password = format!(
            "eliot-{}-{}",
            ulid::Ulid::generate(),
            ulid::Ulid::generate()
        );
        // The capture policy covers the host secrets plus the generated
        // password before any pipe is read: a compromised server must not
        // leak its own credential through the retained tails.
        let mut capture = secrets.to_vec();
        capture.push(password.clone());
        #[cfg(windows)]
        capture.push(shell_config.clone());
        let capture = SecretPolicy::new(capture);
        let http = OpenCodeHttp::new(port, password.clone(), &native_directory)?;

        let mut command = context.command(&launch.program);
        #[cfg(windows)]
        command
            .env("PATH", shell_path)
            .env("OPENCODE_CONFIG_CONTENT", shell_config);
        command
            .arg("serve")
            .arg("--hostname")
            .arg("127.0.0.1")
            .arg("--port")
            .arg(port.to_string())
            .current_dir(&native_directory)
            .env("OPENCODE_PASSWORD", &password)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            // Normal Agent stop preserves the native session and hands any
            // lingering serve process to the daemon's generation Job. The
            // same Job owns retirement after a failed start.
            .kill_on_drop(false);
        #[cfg(windows)]
        eliot_plugin::native_cli::hide_console(&mut command);
        #[cfg(windows)]
        let runtime_child = eliot_plugin::native_transport::spawn_runtime_child(&mut command);
        #[cfg(not(windows))]
        let runtime_child: Option<Result<Child>> = None;
        let mut child = if let Some(child) = runtime_child {
            child.map_err(|error| error.with_where("plugin.opencode.start.spawn"))
        } else {
            command.spawn().map_err(|error| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    capture.redact_text(&format!(
                        "could not start the configured OpenCode serve: {error}"
                    )),
                )
                .with_where("plugin.opencode.start.spawn")
                .with_origin(
                    FailureOrigin::Environment,
                    "OS could not start the native serve binary",
                )
            })
        }?;
        *native_pid = child.id();
        drop(spawn_timing);
        let ready_timing = super::startup::Step::new("serve_readiness");
        let stdout = child.stdout.take().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeSpawn,
                "OpenCode serve stdout was not piped",
            )
            .with_where("plugin.opencode.start.spawn")
        })?;
        let stderr = child.stderr.take().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeSpawn,
                "OpenCode serve stderr was not piped",
            )
        })?;
        // Both pipes drain continuously with the shared redacting tail;
        // stdout carries the `server listening` line and MCP spawn notes.
        let capture = std::sync::Arc::new(capture);
        let (listen_signal, listening) = oneshot::channel();
        let stdout = spawn_stderr_with_line_signal(
            stdout,
            capture.clone(),
            format!("server listening on http://127.0.0.1:{port}"),
            move || {
                drop(super::startup::Step::new("server_listening"));
                let _ = listen_signal.send(());
            },
        );
        let stderr = spawn_stderr(stderr, capture.clone());

        let mut server = Self {
            child,
            stdout: Some(stdout),
            stderr: Some(stderr),
            diagnostic_policy: capture,
            http,
            config_dir,
            native_scope,
        };
        // Readiness shares the start envelope: a loaded cold start gets the
        // full 60 s bound, but the whole launch still answers inside the
        // daemon agent.start budget.
        let ready_deadline = (Instant::now() + NATIVE_READINESS_BUDGET).min(envelope);
        server
            .await_launch_ready(listening, ready_deadline)
            .await
            .map_err(|error| server.diagnostic_error(error))?;
        drop(ready_timing);
        Ok(server)
    }

    /// Wait for the owned server's native listening line. Older outputs or
    /// slow/redirection cases fall back after one normal poll interval.
    /// Neither the line nor the timeout can establish server identity.
    async fn await_launch_ready(
        &mut self,
        listening: oneshot::Receiver<()>,
        deadline: Instant,
    ) -> Result<()> {
        let mut fallback = Retry::new(RetryOperation::ReadinessPoll);
        let exited = tokio::select! {
            result = self.child.wait() => Some(result),
            _ = listening => None,
            _ = fallback.wait(RetryFact::Idempotent, Some(deadline)) => None,
        };
        if let Some(status) = exited {
            return Err(self.startup_exit_error(status));
        }
        self.await_ready(deadline).await
    }

    /// Poll `GET /api/config` until it proves the live server is ours: the
    /// password authenticates it and the config documents name our
    /// per-Agent config file. An early child exit fails fast with the
    /// retained stderr tail attached.
    async fn await_ready(&mut self, deadline: Instant) -> Result<()> {
        use std::ops::ControlFlow;

        poll_idempotent(RetryOperation::ReadinessPoll, deadline, async || {
            match self.child.try_wait() {
                Ok(None) => {}
                Ok(Some(status)) => {
                    return ControlFlow::Break(Err(self.startup_exit_error(Ok(status))));
                }
                Err(error) => return ControlFlow::Break(Err(self.startup_exit_error(Err(error)))),
            }
            let _timing = super::startup::Step::new("serve_config_probe");
            match self.http.get_config(deadline).await {
                Ok(documents) if serves_our_config(&self.config_dir, &documents) => {
                    ControlFlow::Break(Ok(()))
                }
                _ => ControlFlow::Continue(()),
            }
        })
        .await
        .unwrap_or_else(|| {
            Err(Error::new(
                ErrorCode::NativeSpawn,
                "OpenCode serve did not become ready before its deadline",
            ))
        })
    }

    fn startup_exit_error(&self, status: std::io::Result<std::process::ExitStatus>) -> Error {
        let status = match status {
            Ok(status) => status,
            Err(error) => {
                return Error::new(
                    ErrorCode::NativeSpawn,
                    format!("OpenCode serve exit readback failed: {error}"),
                );
            }
        };
        let tail = self
            .stderr
            .as_ref()
            .map(|stderr| stderr.snapshot().text)
            .unwrap_or_default();
        let detail = tail
            .lines()
            .last()
            .filter(|line| !line.trim().is_empty())
            .map(|line| format!(": {line}"))
            .unwrap_or_default();
        Error::new(
            ErrorCode::NativeSpawn,
            format!("OpenCode serve exited during startup ({status}){detail}"),
        )
        .with_where("plugin.opencode.start.spawn")
        .with_exit(status.code())
        .with_origin(
            FailureOrigin::Environment,
            "native serve process exited during startup",
        )
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// Spawn the archive reader server on the retained per-Agent store.
    /// Readiness proves our password and our per-reader config document,
    /// exactly like a start; the caller additionally proves the served store
    /// derives the retained native scope before any delete. Every failure
    /// leaves no running child behind.
    pub async fn spawn_archive_reader(
        launch: ArchiveServerLaunch,
        secrets: &[String],
        envelope: Instant,
    ) -> Result<Self> {
        let native_directory = server_native_directory(&launch.workspace).map_err(|_| {
            Error::new(
                ErrorCode::NativeSpawn,
                "OpenCode archive workspace directory could not be canonicalized",
            )
        })?;
        let config_root = launch.instance_dir.join("config");
        let config_dir = config_root.join("opencode");
        let data_dir = stable_store_dir(&launch.store_root, &launch.agent_id)?;
        let store = SessionStore::retained(&launch.native_scope, &data_dir)?;
        let database = store.legacy_database(&launch.store_root)?;
        let context = ReaderContext {
            workspace: &native_directory,
            environment: &launch.environment,
            config_home: Some(&config_root),
            data_home: store.data_home(&data_dir),
            database: database.as_deref(),
            local_provider: false,
        };
        std::fs::create_dir_all(&config_dir).map_err(|error| {
            Error::new(
                ErrorCode::NativeSpawn,
                format!("OpenCode archive reader config directory could not be created: {error}"),
            )
        })?;
        std::fs::write(
            config_dir.join("opencode.jsonc"),
            provider_config(None, None).to_string(),
        )
        .map_err(|error| {
            Error::new(
                ErrorCode::NativeSpawn,
                format!("OpenCode archive reader config could not be written: {error}"),
            )
        })?;
        let native_scope = store
            .bind_scope(
                &launch.program,
                &context,
                &data_dir,
                Some(&launch.native_scope),
                envelope,
            )
            .await?;
        let port = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    format!("OpenCode loopback port could not be reserved: {error}"),
                )
            })?
            .local_addr()
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    format!("OpenCode loopback port could not be read: {error}"),
                )
            })?
            .port();
        let password = format!(
            "eliot-{}-{}",
            ulid::Ulid::generate(),
            ulid::Ulid::generate()
        );
        let mut capture = secrets.to_vec();
        capture.push(password.clone());
        let capture = SecretPolicy::new(capture);
        let http = OpenCodeHttp::new(port, password.clone(), &native_directory)?;
        let mut command = context.command(&launch.program);
        #[cfg(windows)]
        eliot_plugin::native_cli::hide_console(&mut command);
        command
            .arg("serve")
            .arg("--hostname")
            .arg("127.0.0.1")
            .arg("--port")
            .arg(port.to_string())
            .current_dir(&native_directory)
            .env("OPENCODE_PASSWORD", &password)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            // The daemon's 25 s reader deadline can cancel this future. Kill
            // the direct helper on drop; its reader process remains inside the
            // daemon-owned Job for Windows family cleanup.
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(|error| {
            Error::new(
                ErrorCode::NativeSpawn,
                capture.redact_text(&format!(
                    "could not start the configured OpenCode serve: {error}"
                )),
            )
            .with_where("plugin.opencode.archive.spawn")
            .with_origin(
                FailureOrigin::Environment,
                "OS could not start the native serve binary",
            )
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeSpawn,
                "OpenCode serve stdout was not piped",
            )
            .with_where("plugin.opencode.archive.spawn")
        })?;
        let stderr = child.stderr.take().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeSpawn,
                "OpenCode serve stderr was not piped",
            )
            .with_where("plugin.opencode.archive.spawn")
        })?;
        let capture = std::sync::Arc::new(capture);
        let stdout = spawn_stderr(stdout, capture.clone());
        let stderr = spawn_stderr(stderr, capture.clone());
        let mut server = Self {
            child,
            stdout: Some(stdout),
            stderr: Some(stderr),
            diagnostic_policy: capture,
            http,
            config_dir,
            native_scope,
        };
        let ready_deadline = (Instant::now() + NATIVE_READINESS_BUDGET).min(envelope);
        if let Err(error) = server.await_ready(ready_deadline).await {
            let _ = server
                .terminate(true, Instant::now() + Duration::from_secs(5))
                .await;
            return Err(error);
        }
        Ok(server)
    }

    pub fn http(&self) -> &OpenCodeHttp {
        &self.http
    }

    pub fn native_scope(&self) -> &str {
        &self.native_scope
    }

    pub fn stderr_snapshot(&self) -> eliot_core::StderrSnapshot {
        self.stderr
            .as_ref()
            .map(|capture| capture.snapshot())
            .unwrap_or(eliot_core::StderrSnapshot {
                text: String::new(),
                truncated: false,
                eof: true,
                read_error: false,
            })
    }

    /// Sanitize under the server's live scope and attach the harness stderr
    /// tail as the second diagnostic source when available. Stdout stays out
    /// of the error: it carries only the `server listening` line and spawn notes.
    pub fn diagnostic_error(&self, error: Error) -> Error {
        let stderr = self.stderr.as_ref().map(|_| self.stderr_snapshot());
        eliot_plugin::harness_diagnostic(error, &self.diagnostic_policy, stderr)
    }

    /// End the owned server during cleanup. The generation Job owns any
    /// remaining descendants.
    pub async fn terminate(&mut self, force: bool, deadline: Instant) -> Result<()> {
        let exit = self.terminate_leader(force, deadline).await;
        if exit.is_ok() {
            self.finish_diagnostics(deadline).await;
        }
        exit
    }

    /// Prove the exact server leader exited without waiting for its diagnostic
    /// pipe readers. Stop commits the native EndAck before finishing those pipes.
    pub(crate) async fn terminate_leader(&mut self, force: bool, deadline: Instant) -> Result<()> {
        if self
            .child
            .try_wait()
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeProcess,
                    format!("OpenCode serve exit readback failed: {error}"),
                )
            })?
            .is_some()
        {
            return Ok(());
        }
        if !force {
            // No graceful RPC exists; a short grace lets an in-flight native
            // close settle before the process ends.
            let grace = (Instant::now() + Duration::from_secs(2)).min(deadline);
            if matches!(timeout_at(grace, self.child.wait()).await, Ok(Ok(_))) {
                return Ok(());
            }
        }
        let kill_timed_out = timeout_at(deadline, self.child.kill()).await.is_err();
        // Recheck the process handle even if the cleanup deadline elapsed.
        if matches!(timeout_at(deadline, self.child.wait()).await, Ok(Ok(_)))
            || self.child.try_wait().is_ok_and(|status| status.is_some())
        {
            return Ok(());
        }
        Err(Error::new(
            ErrorCode::Unknown,
            if kill_timed_out {
                "OpenCode serve termination outcome is unknown"
            } else {
                "OpenCode serve exit proof is unknown"
            },
        ))
    }

    pub(crate) async fn finish_diagnostics(&mut self, deadline: Instant) {
        if let Some(stdout) = self.stdout.take() {
            let _ = stdout.finish(deadline).await;
        }
        if let Some(stderr) = self.stderr.take() {
            let _ = stderr.finish(deadline).await;
        }
    }
}

/// The per-Agent session store: `opencode-{agent_id}/data` next to the
/// host-owned `store_root` (the old `instance_dir` parent, `{data_root}/plugins`).
/// The per-generation `instance_dir` does not affect this path. The agent id
/// allowlist keeps the derived segment a single safe path component.
pub(crate) fn stable_store_dir(store_root: &Path, agent_id: &str) -> Result<PathBuf> {
    if !store_root.is_absolute() || store_root.as_os_str().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode store root must be an absolute path",
        ));
    }
    if agent_id.is_empty()
        || agent_id.len() > 64
        || !agent_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode Agent id cannot name a stable session store",
        ));
    }
    Ok(store_root.join(format!("opencode-{agent_id}")).join("data"))
}

/// Our config document path must appear among the effective documents:
/// this proves the server honors the per-Agent `XDG_CONFIG_HOME` and is
/// not serving the owner's global config.
fn serves_our_config(config_dir: &Path, documents: &[crate::native::types::ConfigEntry]) -> bool {
    let wanted = config_dir.join("opencode.jsonc");
    documents.iter().any(|entry| {
        entry.entry_type == "document"
            && entry
                .path
                .as_deref()
                .is_some_and(|path| paths_equal(Path::new(path), &wanted))
    })
}

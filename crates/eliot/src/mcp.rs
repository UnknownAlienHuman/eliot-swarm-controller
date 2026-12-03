//! Thin MCP stdio frontend over the existing authenticated daemon client.
//!
//! Official Rust MCP SDK (`rmcp 3.9.0`) over stdio; the handler implements
//! `ServerHandler` manually (`initialize` via `get_info`, plus `tools/list`
//! and `tools/call`), so no macro feature is required.
//! No embedded Router/Store/second daemon; ordinary MCP uses the existing
//! `eliot_client::client_call`, while `--require-agent` stdio uses its
//! Agent-only sibling. `--require-attempt` is a strict local stdio bootstrap:
//! it requires both Task Attempt environment bindings before using the same
//! client call path. All paths resolve inherited process identity (including a
//! target-scoped Task Attempt credential); restricted paths reject
//! missing/partial/conflicting or Owner/Run/Attempt context before any Owner
//! token lookup.
//!
//! Auth boundary: the `_auth`/`_payload` envelope is built server-side by
//! the daemon client from the inherited environment. Tool arguments
//! (`command`, `args`) can never inject or override credentials, and no
//! credential, token, or raw environment value is echoed to tool output or
//! logs. `swarm_search` reads caller-visible methods and full argument schemas;
//! `swarm_run` maps `{ command, args }` to the existing management client.
//! A mutation call may omit `args.id`: this frontend mints one fresh ULID
//! for that call, forwards it, and returns it as top-level `id` on both success
//! and structured error. A caller that needs to recover after losing the whole
//! response supplies its own stable id, forwarded untouched for dispatcher validation. This frontend never auto-retries a call,
//! never pretends rollback on cancel, and never replays.
//! Incoming stdio frames are bounded by the SDK's own transport limit; the
//! peer-facing `params` size reuses the daemon 4 MiB frame limit.
//! stdout is MCP protocol only, diagnostics go to stderr. The optional
//! loopback StreamableHTTP frontend in [`http`] reuses the same handler.
//! HTTP sessions additionally receive committed owner events
//! (`x.user.notify`, `x.user.agent.attention`) as `notifications/message`
//! (one long-poll task per initialized session, normalized payloads only);
//! stdio advertises no logging capability and is unchanged.

mod bounded_io;
mod http;
mod origin_auth;

use eliot_core::ErrorCode;
pub use http::AgentMcpBridge;
pub use http::run_http;

use std::path::{Path, PathBuf};

use eliot_core::Event;
use eliot_core::api::discovery::is_mutation_id_method;
use eliot_core::api::{
    EventsBoundsRequest, EventsBoundsResponse, EventsFilter, EventsSubscribeRequest,
    EventsSubscribeResponse,
};
use rmcp::ErrorData as McpError;
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, Implementation, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, ServerNotification,
    SetLevelRequestMethod, Tool, ToolAnnotations,
};
#[allow(
    deprecated,
    reason = "The required rmcp 3.9 logging surface remains functional under SEP-2577."
)] // SEP-2577: logging is deprecated but functional in rmcp 3.9.
use rmcp::model::{
    LoggingLevel, LoggingMessageNotification, LoggingMessageNotificationParam,
    SetLevelRequestParams,
};
use rmcp::service::{MaybeSendFuture, NotificationContext, Peer, RequestContext, RoleServer};
use serde_json::{Map, Value, json};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use tokio_util::sync::CancellationToken;

const SEARCH_TOOL: &str = "swarm_search";
const RUN_TOOL: &str = "swarm_run";
const SEARCH_LIMIT: usize = 10;
const SEARCH_DESCRIPTION: &str = "Find registered Swarm operations visible to your identity, with summaries and full argument schemas.";
const RUN_DESCRIPTION: &str = "Call a registered Swarm operation with inherited authentication. Omit a mutation id to mint one; retain it for same-id readback after an uncertain outcome. Never retry a mutation automatically.";
const REQUIRE_AGENT_INSTRUCTIONS: &str = "Use swarm_search(query) to find registered methods and their argument schemas, then swarm_run(command,args) to call one. Identity is inherited; never pass credentials. Keep caller-provided mutation ids. After an uncertain mutation outcome, read back using the same id; never automatically retry.";

const INVALID_ARGS_MESSAGE: &str = "tool arguments do not match the selected Swarm tool schema";

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchArgs {
    query: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RunArgs {
    command: String,
    args: Map<String, Value>,
}

/// MCP stdio entry point. The `data_dir` already comes from `--data-dir` /
/// `ELIOT_HOME` resolution in `main.rs`; no daemon is started here.
pub async fn run_stdio(
    data_dir: PathBuf,
    require_agent: bool,
    require_attempt: bool,
) -> Result<(), String> {
    if require_agent {
        eliot_client::require_agent_identity(&data_dir)
            .map_err(|error| format!("{}: {}", error.code, error.message))?;
    } else if require_attempt {
        // Codex may start the MCP transport while applying a revision. Its
        // first business call still authenticates against the Store.
        eliot_client::require_attempt_identity(&data_dir)
            .map_err(|error| format!("{}: {}", error.code, error.message))?;
    } else {
        eliot_client::client_call(&data_dir, "api.identity", json!({}))
            .await
            .map_err(|error| format!("{}: {}", error.code, error.message))?;
    }
    #[allow(
        deprecated,
        reason = "The required rmcp 3.9 logging surface remains functional under SEP-2577."
    )] // SEP-2577: LoggingLevel default is deprecated but functional in rmcp 3.9.
    let handler = EliotMcpHandler {
        data_dir,
        notify_owner_events: false,
        require_agent,
        agent_http: false,
        shutdown: CancellationToken::new(),
        notify_spawned: Arc::new(AtomicBool::new(false)),
        session_lifetime: Arc::new(origin_auth::SessionLifetime::default()),
        log_level: Arc::new(RwLock::new(LoggingLevel::Info)),
    };
    let (stdin, stdout) = rmcp::transport::io::stdio();
    let stdout = bounded_io::BoundedLineWriter::new(stdout, eliot_client::MAX_RPC_FRAME_BYTES);
    let transport = rmcp::transport::async_rw::AsyncRwTransport::new(stdin, stdout)
        .with_max_line_length(eliot_client::MAX_RPC_FRAME_BYTES);
    let service = rmcp::service::serve_server(handler, transport)
        .await
        .map_err(|_| "mcp stdio initialization failed".to_owned())?;
    let _reason = service
        .waiting()
        .await
        .map_err(|_| "mcp stdio transport closed".to_owned())?;
    Ok(())
}

#[derive(Clone)]
struct EliotMcpHandler {
    data_dir: PathBuf,
    /// Advertise the Agent-scoped tool and prohibit Owner fallback.
    require_agent: bool,
    /// Agent HTTP uses request-bound identity, never the process environment.
    agent_http: bool,
    /// True only for HTTP sessions: advertise `logging` and spawn the one
    /// owner-event delivery task on initialize. Stdio stays `false`.
    notify_owner_events: bool,
    /// Server shutdown token; the session task ends when it fires.
    shutdown: CancellationToken,
    /// Guards the one-task-per-session invariant against repeated
    /// `notifications/initialized` deliveries.
    notify_spawned: Arc<AtomicBool>,
    /// Last SDK handler clone releases its actual session reservation.
    session_lifetime: Arc<origin_auth::SessionLifetime>,
    /// Per-session `logging/setLevel` minimum severity (default `Info`).
    /// Written by `set_level`, read by the session notify task.
    #[allow(
        deprecated,
        reason = "The required rmcp 3.9 logging surface remains functional under SEP-2577."
    )] // SEP-2577: LoggingLevel is deprecated but functional in rmcp 3.9.
    log_level: Arc<RwLock<LoggingLevel>>,
}

impl ServerHandler for EliotMcpHandler {
    fn initialize(
        &self,
        request: rmcp::model::InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<rmcp::model::InitializeResult, McpError>> + MaybeSendFuture + '_
    {
        if self.notify_owner_events {
            let verified = context
                .extensions
                .get::<axum::http::request::Parts>()
                .and_then(|parts| parts.extensions.get::<origin_auth::VerifiedRequest>());
            if verified.is_none_or(|verified| self.session_lifetime.bind(verified).is_err()) {
                return std::future::ready(Err(McpError::invalid_request(
                    "verified session reservation is missing",
                    None,
                )));
            }
        }
        context.peer.set_peer_info(request.clone());
        std::future::ready(self.negotiate_initialize(&request))
    }

    fn get_info(&self) -> ServerConfig {
        let config = ServerConfig::new(server_capabilities(self.notify_owner_events))
            .with_server_info(Implementation::new("eliot", env!("CARGO_PKG_VERSION")));
        if self.require_agent {
            config.with_instructions(REQUIRE_AGENT_INSTRUCTIONS)
        } else {
            config
        }
    }

    fn on_initialized(
        &self,
        context: NotificationContext<RoleServer>,
    ) -> impl Future<Output = ()> + MaybeSendFuture + '_ {
        let verified = context
            .extensions
            .get::<axum::http::request::Parts>()
            .and_then(|parts| parts.extensions.get::<origin_auth::VerifiedRequest>())
            .cloned();
        if self.notify_owner_events
            && let Some(verified) = verified
            && verified.context.session_id.is_some()
            && !self.notify_spawned.swap(true, Ordering::SeqCst)
        {
            spawn_owner_notify_task(
                self.data_dir.clone(),
                context.peer,
                self.shutdown.clone(),
                self.log_level.clone(),
                verified.context,
                verified.lease,
            );
        }
        std::future::ready(())
    }

    #[allow(
        deprecated,
        reason = "The required rmcp 3.9 logging surface remains functional under SEP-2577."
    )] // SEP-2577: setLevel is deprecated but functional in rmcp 3.9.
    fn set_level(
        &self,
        request: SetLevelRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<(), McpError>> + MaybeSendFuture + '_ {
        if !self.notify_owner_events {
            return std::future::ready(Err(McpError::method_not_found::<SetLevelRequestMethod>()));
        }
        match self.log_level.write() {
            Ok(mut level) => {
                *level = request.level;
                std::future::ready(Ok(()))
            }
            Err(_) => std::future::ready(Err(McpError::internal_error(
                "logging level unavailable",
                None,
            ))),
        }
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<ListToolsResult, McpError>> + MaybeSendFuture + '_ {
        std::future::ready(Ok(ListToolsResult::with_all_items(vec![
            search_tool_definition(),
            run_tool_definition(),
        ])))
    }

    fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<CallToolResponse, McpError>> + MaybeSendFuture + '_ {
        let data_dir = self.data_dir.clone();
        let request_id = serde_json::to_value(&context.id).unwrap_or(Value::Null);
        let remote = verified_remote(&context.extensions, Some(request_id.clone()));
        let http = self.notify_owner_events;
        let require_agent = self.require_agent;
        let agent_http = self.agent_http;
        let agent_identity = agent_http
            .then(|| context_agent_http_identity(&context))
            .flatten();
        async move {
            if http && remote.is_none() {
                return Err(McpError::invalid_request(
                    "verified HTTP identity is missing",
                    None,
                ));
            }
            if !matches!(request.name.as_ref(), SEARCH_TOOL | RUN_TOOL) {
                return Err(McpError::invalid_params("tool not found", None));
            }
            let args = request
                .arguments
                .map(Value::Object)
                .ok_or_else(|| McpError::invalid_params(INVALID_ARGS_MESSAGE, None))?;
            if request.name.as_ref() == SEARCH_TOOL {
                let parsed: SearchArgs = serde_json::from_value(args)
                    .map_err(|_| McpError::invalid_params(INVALID_ARGS_MESSAGE, None))?;
                if parsed.query.len() > 128 {
                    return Err(McpError::invalid_params(INVALID_ARGS_MESSAGE, None));
                }
                let result = search_methods(
                    &data_dir,
                    &parsed.query,
                    remote.as_ref(),
                    require_agent,
                    agent_http,
                    agent_identity.as_ref(),
                )
                .await;
                return match result {
                    Ok(value) => Ok(CallToolResult::structured(value).into()),
                    Err(error) => Ok(CallToolResult::structured_error(mcp_error_value(
                        &error,
                        &request_id,
                        None,
                    ))
                    .into()),
                };
            }
            let parsed: RunArgs = serde_json::from_value(args)
                .map_err(|_| McpError::invalid_params(INVALID_ARGS_MESSAGE, None))?;
            if parsed.command.trim().is_empty() {
                return Err(McpError::invalid_params(INVALID_ARGS_MESSAGE, None));
            }
            let mut params_map = parsed.args;
            let output_id = mutation_caller_id(&parsed.command, &mut params_map);
            let params = Value::Object(params_map);
            if let Ok(encoded) = serde_json::to_string(&params)
                && encoded.len().saturating_add(1) > eliot_client::MAX_RPC_FRAME_BYTES
            {
                let error = eliot_core::Error::new(ErrorCode::FrameTooLarge, "frame_too_large");
                return Ok(CallToolResult::structured_error(mcp_error_value(
                    &error,
                    &request_id,
                    output_id.as_ref(),
                ))
                .into());
            }
            let result = authenticated_tool_call(
                &data_dir,
                &parsed.command,
                params,
                remote.as_ref(),
                require_agent,
                agent_http,
                agent_identity.as_ref(),
            )
            .await;
            match result {
                Ok(value) => {
                    let output = success_output(&parsed.command, &value, output_id.as_ref(), http);
                    Ok(CallToolResult::structured(output).into())
                }
                Err(error) => Ok(CallToolResult::structured_error(mcp_error_value(
                    &error,
                    &request_id,
                    output_id.as_ref(),
                ))
                .into()),
            }
        }
    }
}

#[derive(Clone)]
struct AgentHttpIdentity {
    agent_id: String,
    generation: i64,
    token: String,
}

fn context_agent_http_identity(context: &RequestContext<RoleServer>) -> Option<AgentHttpIdentity> {
    context
        .extensions
        .get::<axum::http::request::Parts>()?
        .extensions
        .get::<AgentHttpIdentity>()
        .cloned()
}

/// Mint one fresh ULID into `args` when a registered mutation call omits `id`
/// (absent or null). Return the explicit or minted caller id for response
/// readback. Non-mutation methods and unknown methods pass through unchanged.
fn mutation_caller_id(method: &str, params: &mut Map<String, Value>) -> Option<Value> {
    if !is_mutation_id_method(method) {
        return None;
    }
    match params.get("id") {
        Some(Value::String(id)) if id.len() <= eliot_core::limits::MAX_COMMAND_ID_BYTES => {
            return Some(Value::String(id.clone()));
        }
        Some(Value::Null) | None => {}
        _ => return None,
    }
    let id = ulid::Ulid::generate().to_string();
    params.insert("id".to_owned(), Value::String(id.clone()));
    Some(Value::String(id))
}

/// Preserve the underlying method result envelope and echo a mutation caller
/// id at top-level so the caller can retain it for exact readback.
fn success_output(method: &str, value: &Value, caller_id: Option<&Value>, http: bool) -> Value {
    let mut output = if http {
        json!({"method": method, "result": value["result"], "remote_call": value["remote_call"]})
    } else {
        json!({"method": method, "result": value})
    };
    if method == "api.help" {
        let help = &mut output["result"];
        // The daemon example is valid for direct RPC. Only this bridge can mint its id.
        if help.get("request_schema").is_none()
            && help["method"].as_str().is_some_and(|method| {
                !method.starts_with("inference.") && is_mutation_id_method(method)
            })
            && let Some(params) = help
                .get_mut("example")
                .and_then(|example| example.get_mut("params"))
                .and_then(Value::as_object_mut)
        {
            params.remove("id");
        }
    }
    if let Some(id) = caller_id
        && let Some(map) = output.as_object_mut()
    {
        map.insert("id".to_owned(), id.clone());
    }
    output
}

/// Serialize a daemon [`eliot_core::Error`] for MCP `structuredContent`.
///
/// Uses the Core error serializer so tool failures keep `code`, `message`
/// and the optional bounded, redacted `diagnostics` (source labels plus
/// truncation/EOF/read-error flags) that local RPC already carries. The
/// `structured_error` duplicates the value in both `content.text` and
/// `structuredContent`, and the JSON-RPC envelope echoes the request id,
/// so optional diagnostics are further budgeted against the complete
/// encoded response (id plus duplicated text plus envelope): tails are
/// shortened with `truncated` set, or dropped entirely, until the line
/// (plus newline) fits [`eliot_client::MAX_RPC_FRAME_BYTES`]. The primary
/// code, message and caller mutation id take priority over optional diagnostics.
fn mcp_error_value(
    error: &eliot_core::Error,
    request_id: &Value,
    caller_id: Option<&Value>,
) -> Value {
    let mut budget = eliot_core::MAX_STDERR_DIAGNOSTIC_BYTES;
    loop {
        let mut diagnostics = error.diagnostics.clone();
        eliot_core::bound_stderr_diagnostics(&mut diagnostics, budget);
        let mut candidate = error.clone();
        candidate.diagnostics = diagnostics;
        let mut value = serde_json::to_value(&candidate).unwrap_or_else(|_| {
            json!({
                "code": error.code,
                "message": error.message,
            })
        });
        if let Some(id) = caller_id {
            value["id"] = id.clone();
        }
        if mcp_error_response_fits(&value, request_id) {
            return value;
        }
        if value.get("diagnostics").is_none() || budget == 0 {
            return value;
        }
        budget /= 2;
    }
}

/// Check the complete encoded stdio response line (JSON-RPC envelope with
/// the echoed request id plus the duplicated error text) against the frame
/// bound, including the trailing newline.
fn mcp_error_response_fits(error_value: &Value, request_id: &Value) -> bool {
    let Ok(result_value) =
        serde_json::to_value(CallToolResult::structured_error(error_value.clone()))
    else {
        return false;
    };
    let envelope = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "result": result_value,
    });
    serde_json::to_vec(&envelope)
        .is_ok_and(|bytes| bytes.len().saturating_add(1) <= eliot_client::MAX_RPC_FRAME_BYTES)
}

/// Search only methods visible to this authenticated caller. `api.methods`
/// and each `api.help` pass through the same local/Agent/remote client path as
/// `swarm_run`; full schemas are fetched only for a bounded result page. Local
/// Task Attempt stdio therefore uses the same Attempt principal for discovery
/// and execution, rather than falling back to Owner authority.
async fn search_methods(
    data_dir: &Path,
    query: &str,
    remote: Option<&eliot_core::RemoteCallContext>,
    require_agent: bool,
    agent_http: bool,
    agent_identity: Option<&AgentHttpIdentity>,
) -> eliot_core::Result<Value> {
    let page = authenticated_tool_call(
        data_dir,
        "api.methods",
        json!({ "query": query, "limit": SEARCH_LIMIT, "full": true }),
        remote,
        require_agent,
        agent_http,
        agent_identity,
    )
    .await?;
    let page = unwrap_remote_result(page);
    let methods = page
        .get("methods")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            eliot_core::Error::new(ErrorCode::Unknown, "method search response is invalid")
        })?;
    let mut found = Vec::with_capacity(methods.len().min(SEARCH_LIMIT));
    for method in methods.iter().take(SEARCH_LIMIT) {
        let Some(name) = method.get("method").and_then(Value::as_str) else {
            continue;
        };
        let help = authenticated_tool_call(
            data_dir,
            "api.help",
            json!({ "method": name, "full": true }),
            remote,
            require_agent,
            agent_http,
            agent_identity,
        )
        .await?;
        let help = unwrap_remote_result(help);
        found.push(json!({
            "name": name,
            "summary": help.get("summary").cloned().unwrap_or_else(|| method.get("summary").cloned().unwrap_or(Value::Null)),
            "arguments": help.get("request_schema").cloned().unwrap_or(Value::Null),
        }));
    }
    let result = json!({ "methods": found, "truncated": page["next"].is_string() });
    if serde_json::to_vec(&CallToolResult::structured(result.clone()))
        .is_ok_and(|bytes| bytes.len().saturating_add(4096) <= eliot_client::MAX_RPC_FRAME_BYTES)
    {
        Ok(result)
    } else {
        Err(eliot_core::Error::new(
            ErrorCode::FrameTooLarge,
            "method search result exceeds the MCP frame limit",
        ))
    }
}

fn unwrap_remote_result(value: Value) -> Value {
    value.get("result").cloned().unwrap_or(value)
}

async fn authenticated_tool_call(
    data_dir: &Path,
    method: &str,
    params: Value,
    remote: Option<&eliot_core::RemoteCallContext>,
    require_agent: bool,
    agent_http: bool,
    agent_identity: Option<&AgentHttpIdentity>,
) -> eliot_core::Result<Value> {
    match remote {
        Some(remote) => {
            eliot_client::client_call_with_remote_mcp_tool(data_dir, method, params, remote).await
        }
        None if require_agent => {
            let call_id = ulid::Ulid::generate().to_string();
            if agent_http {
                match agent_identity {
                    Some(identity) => {
                        eliot_client::client_call_with_explicit_agent_mcp_tool(
                            data_dir,
                            method,
                            params,
                            &call_id,
                            &identity.agent_id,
                            identity.generation,
                            &identity.token,
                        )
                        .await
                    }
                    None => Err(eliot_core::Error::new(
                        ErrorCode::NotAllowed,
                        "Agent MCP request identity is missing",
                    )),
                }
            } else {
                eliot_client::client_call_with_agent_mcp_tool(data_dir, method, params, &call_id)
                    .await
            }
        }
        None => eliot_client::client_call(data_dir, method, params).await,
    }
}

fn search_tool_definition() -> Tool {
    let schema = Arc::new(
        serde_json::from_value(json!({
            "type": "object",
            "properties": { "query": { "type": "string", "maxLength": 128 } },
            "required": ["query"],
            "additionalProperties": false
        }))
        .unwrap_or_default(),
    );
    Tool::new(SEARCH_TOOL, SEARCH_DESCRIPTION, schema)
        .with_annotations(ToolAnnotations::new().read_only(true).open_world(false))
}

fn run_tool_definition() -> Tool {
    let schema = Arc::new(
        serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "command": { "type": "string", "description": "Canonical registered Eliot method." },
                "args": { "type": "object", "description": "Method arguments; authentication is inherited and cannot be overridden." }
            },
            "required": ["command", "args"],
            "additionalProperties": false
        }))
        .unwrap_or_default(),
    );
    Tool::new(RUN_TOOL, RUN_DESCRIPTION, schema)
        .with_annotations(ToolAnnotations::new().read_only(false).open_world(false))
}

/// Committed event kinds delivered to HTTP sessions. Anything else is
/// skipped after advancing the cursor, so one task observes the whole
/// committed log without fanning out.
const NOTIFY_EVENT_KINDS: [&str; 2] = ["x.user.notify", eliot_core::api::ATTENTION_EVENT_KIND];
const NOTIFY_PAGE_SIZE: usize = 100;
const NOTIFY_WAIT_MS: u64 = 1_000;
const NOTIFY_LOGGER: &str = "eliot";

/// Tools always; `logging` only for HTTP sessions.
///
/// The `allow` is SEP-2577 scope: logging is deprecated but functional and
/// is the only server-to-client message channel in rmcp 3.9.
#[allow(
    deprecated,
    reason = "The required rmcp 3.9 logging surface remains functional under SEP-2577."
)]
fn server_capabilities(notify_owner_events: bool) -> ServerCapabilities {
    let builder = ServerCapabilities::builder().enable_tools();
    if notify_owner_events {
        builder.enable_logging().build()
    } else {
        builder.build()
    }
}

/// Spawn the single owner-event delivery task for one initialized HTTP
/// session. The task long-polls `events.subscribe` from the current tip
/// (live events only, no history replay) and ends on server shutdown,
/// peer/transport closure, or daemon error. Peer closure is probed every
/// poll cycle through the SDK channel, so an idle session with no matching
/// event still ends promptly (at most one in-flight long-poll past the
/// disconnect). Assertion expiry pauses reads until verified session renewal;
/// it does not destroy the existing task or cursor. Other daemon/transport
/// failures end the task until the client opens a new session.
#[allow(
    deprecated,
    reason = "The required rmcp 3.9 logging surface remains functional under SEP-2577."
)] // SEP-2577: LoggingLevel is deprecated but functional in rmcp 3.9.
fn spawn_owner_notify_task(
    data_dir: PathBuf,
    peer: Peer<RoleServer>,
    shutdown: CancellationToken,
    log_level: Arc<RwLock<LoggingLevel>>,
    remote: eliot_core::RemoteCallContext,
    lease: Arc<origin_auth::SessionLease>,
) {
    tokio::spawn(async move {
        let Some(mut after) =
            current_tip_remote(&data_dir, &remote, &lease, &peer, &shutdown).await
        else {
            return;
        };
        loop {
            // Native close signal: the SDK drops the session peer channel
            // when the session ends, so `is_transport_closed` observes a
            // dead session here even when no send ever fails.
            if peer.is_transport_closed() {
                return;
            }
            let params = EventsSubscribeRequest {
                after,
                limit: NOTIFY_PAGE_SIZE,
                filter: EventsFilter::default(),
                wait_ms: NOTIFY_WAIT_MS,
            };
            if params.validate().is_err() {
                return;
            }
            let Some(response) = session_read::<EventsSubscribeResponse>(
                &data_dir,
                "events.subscribe",
                &params,
                &remote,
                &lease,
                &peer,
                &shutdown,
            )
            .await
            else {
                return;
            };
            if response.validate(after).is_err() {
                return;
            }
            let minimum = log_level
                .read()
                .map(|level| *level)
                .unwrap_or(LoggingLevel::Info);
            let mut authorized = true;
            for event in &response.events {
                if !lease
                    .current_authorization()
                    .is_some_and(|authorization| !authorization.expired)
                {
                    authorized = false;
                    break;
                }
                if let Some((level, data)) = normalize_owner_event(event)
                    && severity(&level) >= severity(&minimum)
                    && peer
                        .send_notification(owner_notification(level, data))
                        .await
                        .is_err()
                {
                    return;
                }
            }
            if authorized {
                after = response.next;
            }
        }
    });
}

/// Read the allocated journal tip once so a new session delivers live events
/// only. `None` (daemon error or invalid response) aborts the task.
async fn current_tip_remote(
    data_dir: &Path,
    remote: &eliot_core::RemoteCallContext,
    lease: &origin_auth::SessionLease,
    peer: &Peer<RoleServer>,
    shutdown: &CancellationToken,
) -> Option<i64> {
    let params = EventsBoundsRequest::default();
    if params.validate().is_err() {
        return None;
    }
    let response: EventsBoundsResponse = session_read(
        data_dir,
        "events.bounds",
        &params,
        remote,
        lease,
        peer,
        shutdown,
    )
    .await?;
    response.validate().ok()?;
    Some(response.hi)
}

/// Renew only the existing notification task's read-only polls. Cancellation,
/// expiry or renewal leaves its cursor unchanged; no write is retried here.
#[expect(
    clippy::disallowed_methods,
    reason = "The session poll owns its bounded authorization-renewal wait."
)]
async fn session_read<R: serde::de::DeserializeOwned>(
    data_dir: &Path,
    method: &str,
    params: &impl serde::Serialize,
    remote: &eliot_core::RemoteCallContext,
    lease: &origin_auth::SessionLease,
    peer: &Peer<RoleServer>,
    shutdown: &CancellationToken,
) -> Option<R> {
    if !matches!(method, "events.bounds" | "events.subscribe") {
        return None;
    }
    let mut renewals = lease.subscribe();
    loop {
        if peer.is_transport_closed() {
            return None;
        }
        // Latch expiration before reading the current watch generation. A
        // verified concurrent renewal remains observable by changed().
        lease.current_authorization()?;
        let authorization = (*renewals.borrow_and_update())?;
        if authorization.expired {
            tokio::select! {
                () = shutdown.cancelled() => return None,
                changed = renewals.changed() => { changed.ok()?; },
                () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {},
            }
            continue;
        }
        let mut current = remote.clone();
        current.expires_at = authorization.expires_at;
        tokio::select! {
            () = shutdown.cancelled() => return None,
            changed = renewals.changed() => { changed.ok()?; },
            () = tokio::time::sleep_until(tokio::time::Instant::from_std(authorization.deadline)) => { lease.current_authorization(); },
            result = remote_read(data_dir, method, params, Some(&current)) => {
                match result {
                    Ok(response) => return Some(response),
                    Err(_) if lease.current_authorization().is_some_and(|latest|
                        latest.expires_at > authorization.expires_at || latest.expired) => {},
                    Err(_) => return None,
                }
            },
        }
    }
}

fn verified_remote(
    extensions: &rmcp::model::Extensions,
    request_id: Option<Value>,
) -> Option<eliot_core::RemoteCallContext> {
    let parts = extensions.get::<axum::http::request::Parts>()?;
    let verified = parts.extensions.get::<origin_auth::VerifiedRequest>()?;
    let mut context = verified.context.clone();
    context.mcp_request_id = request_id;
    context.call_id = ulid::Ulid::generate().to_string();
    context.validate().ok()?;
    (context.expires_at > origin_auth::now_seconds()).then_some(context)
}

async fn remote_read<R: serde::de::DeserializeOwned>(
    data_dir: &Path,
    method: &str,
    params: &impl serde::Serialize,
    remote: Option<&eliot_core::RemoteCallContext>,
) -> eliot_core::Result<R> {
    match remote {
        None => eliot_client::client_call_typed(data_dir, method, params).await,
        Some(context) => {
            let mut context = context.clone();
            context.call_id = ulid::Ulid::generate().to_string();
            let params = serde_json::to_value(params)
                .map_err(|_| eliot_core::Error::new(ErrorCode::Invalid, "invalid remote query"))?;
            let response =
                eliot_client::client_call_with_remote_context(data_dir, method, params, &context)
                    .await?;
            serde_json::from_value(response["result"].clone()).map_err(|_| {
                eliot_core::Error::new(ErrorCode::Unknown, "remote query response is invalid")
            })
        }
    }
}

/// Map one committed event to its owner-facing logging level and payload,
/// or `None` when the kind is not delivered. Only normalized scalar fields
/// cross this boundary: never raw tool args, environment, credentials, or
/// log bodies. Malformed data is skipped, never forwarded raw.
#[allow(
    deprecated,
    reason = "The required rmcp 3.9 logging surface remains functional under SEP-2577."
)] // SEP-2577: LoggingLevel is deprecated but functional in rmcp 3.9.
fn normalize_owner_event(event: &Event) -> Option<(LoggingLevel, Value)> {
    if !NOTIFY_EVENT_KINDS.contains(&event.kind.as_str()) {
        return None;
    }
    let (level, mut payload) = match event.kind.as_str() {
        "x.user.notify" => {
            let message = event.data.get("message")?.as_str()?;
            let mut payload = json!({
                "kind": event.kind,
                "seq": event.seq,
                "message": message,
            });
            if let Some(title) = event.data.get("title").and_then(Value::as_str) {
                payload["title"] = Value::String(title.to_owned());
            }
            Some((LoggingLevel::Info, payload))
        }
        eliot_core::api::ATTENTION_EVENT_KIND => {
            let report = event.data.get("data")?;
            let incident_id = report.get("incident_id")?.as_str()?;
            let phase = report.get("phase")?.as_str()?;
            // Attention is never routine: incidents warn, recoveries inform,
            // and unknown future phases warn rather than vanish.
            let level = match phase {
                "incident" => LoggingLevel::Warning,
                "recovery" => LoggingLevel::Info,
                _ => LoggingLevel::Warning,
            };
            let mut payload = json!({
                "kind": event.kind,
                "seq": event.seq,
                "incident_id": incident_id,
                "phase": phase,
            });
            if let Some(reason) = report.get("reason").and_then(Value::as_str) {
                payload["reason"] = Value::String(reason.to_owned());
            }
            if let Some(agent) = report.get("agent_id").and_then(Value::as_str) {
                payload["agent_id"] = Value::String(agent.to_owned());
            }
            if let Some(generation) = report.get("generation").and_then(Value::as_i64) {
                payload["generation"] = Value::from(generation);
            }
            if let Some(observed_at) = report.get("observed_at").and_then(Value::as_i64) {
                payload["observed_at"] = Value::from(observed_at);
            }
            if let Some(activity) = report.get("activity").and_then(Value::as_str) {
                payload["activity"] = Value::String(activity.to_owned());
            }
            if let Some(agent_state) = report.get("agent_state").and_then(Value::as_str) {
                payload["agent_state"] = Value::String(agent_state.to_owned());
            }
            if let Some(source_health) = report.get("source_health").and_then(Value::as_bool) {
                payload["source_health"] = Value::from(source_health);
            }
            if let Some(progress_age_ms) = report.get("progress_age_ms").and_then(Value::as_i64) {
                payload["progress_age_ms"] = Value::from(progress_age_ms);
            }
            if let Some(tool_coverage) = report.get("tool_coverage").and_then(Value::as_str) {
                payload["tool_coverage"] = Value::String(tool_coverage.to_owned());
            }
            if let Some(native) = report.get("native_status").and_then(Value::as_object) {
                if let Some(freshness) = native.get("freshness").and_then(Value::as_str) {
                    payload["native_freshness"] = Value::String(freshness.to_owned());
                }
                if let Some(basis) = native.get("basis").and_then(Value::as_str) {
                    payload["native_basis"] = Value::String(basis.to_owned());
                }
                if let Some(state) = native.get("state").and_then(Value::as_str) {
                    payload["native_state"] = Value::String(state.to_owned());
                }
                if let Some(error) = native.get("error_code").and_then(Value::as_str) {
                    payload["native_error"] = Value::String(error.to_owned());
                }
            }
            Some((level, payload))
        }
        _ => None,
    }?;
    if let Some(remote) = event
        .cause
        .as_ref()
        .and_then(|cause| cause.remote_call.as_ref())
    {
        remote.validate().ok()?;
        payload["remote_call"] = serde_json::to_value(remote).ok()?;
    }
    Some((level, payload))
}

/// Syslog severity rank for [`LoggingLevel`]: higher is more severe. Only
/// `Info`/`Warning` are ever emitted; the full rank keeps client minimums
/// (e.g. `warning`) filtering exactly.
#[allow(
    deprecated,
    reason = "The required rmcp 3.9 logging surface remains functional under SEP-2577."
)] // SEP-2577: LoggingLevel is deprecated but functional in rmcp 3.9.
fn severity(level: &LoggingLevel) -> u8 {
    match level {
        LoggingLevel::Debug => 0,
        LoggingLevel::Info => 1,
        LoggingLevel::Notice => 2,
        LoggingLevel::Warning => 3,
        LoggingLevel::Error => 4,
        LoggingLevel::Critical => 5,
        LoggingLevel::Alert => 6,
        LoggingLevel::Emergency => 7,
    }
}

/// Build one `notifications/message` envelope for the session peer.
/// `clientInfo` is never read: the peer is the owner service principal by
/// verified origin identity and the owner-only Access application,
/// and the logger name is fixed.
#[allow(
    deprecated,
    reason = "The required rmcp 3.9 logging surface remains functional under SEP-2577."
)] // SEP-2577: deprecated but functional in rmcp 3.9.
fn owner_notification(level: LoggingLevel, data: Value) -> ServerNotification {
    ServerNotification::LoggingMessageNotification(LoggingMessageNotification::new(
        LoggingMessageNotificationParam::new(level, data).with_logger(NOTIFY_LOGGER),
    ))
}

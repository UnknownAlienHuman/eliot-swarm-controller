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
//! `swarm_read` accepts only registry read methods (`!mutates`) through the
//! same dispatch path, so read-only MCP clients can use it; anything else is
//! refused with structured `not_allowed` before dispatch.
//! A mutation call may omit `args.id`: this frontend mints one fresh ULID
//! for that call, forwards it, and returns it as top-level `id` on both success
//! and structured error. A caller that needs to recover after losing the whole
//! response supplies its own stable id, forwarded untouched for dispatcher validation. This frontend never auto-retries a call,
//! never pretends rollback on cancel, and never replays.
//! Incoming stdio frames are bounded by the SDK's own transport limit; the
//! peer-facing `params` size reuses the daemon 4 MiB frame limit.
//! stdout is MCP protocol only, diagnostics go to stderr. The optional
//! loopback StreamableHTTP frontend in [`http`] reuses the same handler.
//! HTTP discovery and calls carry the verified request identity through a
//! supervisor credential; remote authority and project scope are decided by
//! the daemon for both operations.

mod bounded_io;
mod http;
mod origin_auth;

use eliot_client::{CheckedCallError, CheckedReplyShape, client_call_checked};
use eliot_core::ErrorCode;
pub use http::AgentMcpBridge;
pub use http::run_http;

use std::path::{Path, PathBuf};

use crate::task_edit::{
    TaskFieldEditPreparation, TaskFieldEdits, prepare_task_field_edit, read_field_edit_race,
};
use eliot_core::api::{
    TaskEditRequest,
    discovery::{Checked, is_mutation_id_method},
};
use rmcp::ErrorData as McpError;
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, Implementation, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool, ToolAnnotations,
};
use rmcp::service::{MaybeSendFuture, RequestContext, RoleServer};
use serde_json::{Map, Value, json};
use std::sync::Arc;

const SEARCH_TOOL: &str = "swarm_search";
const RUN_TOOL: &str = "swarm_run";
const READ_TOOL: &str = "swarm_read";
const TASK_EDIT_TOOL: &str = "swarm_task_edit";
const SEARCH_LIMIT: usize = 10;
/// Leave room for the JSON-RPC result envelope when accepting a stdio frame.
const MCP_RESPONSE_ENVELOPE_RESERVE_BYTES: usize = 16 * 1024;
const MCP_RECEIPT_STATE_MAX_BYTES: usize = 512;
const SEARCH_DESCRIPTION: &str = "Find registered Swarm operations visible to your identity, with summaries and full argument schemas.";
const RUN_DESCRIPTION: &str = "Call a registered Swarm operation with inherited authentication. Omit a mutation id to mint one; retain it for same-id readback after an uncertain outcome. Never retry a mutation automatically.";
const REMOTE_RUN_DESCRIPTION: &str = "Call a registered Swarm operation allowed by your Grant. Supply and retain a mutation id for readback if you lose the reply. Never retry a mutation automatically.";
const READ_DESCRIPTION: &str = "Call a registered Swarm read operation with inherited authentication and the same Project scope as swarm_run.";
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

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskFieldEditArgs {
    id: Option<String>,
    task_id: String,
    expected_rev: Option<i64>,
    fields: TaskFieldEdits,
}

/// MCP stdio entry point. The `data_dir` already comes from `--data-dir` /
/// `ELIOT_HOME` resolution in `main.rs`; no daemon is started here.
pub async fn run_stdio(
    data_dir: PathBuf,
    require_agent: bool,
    require_attempt: bool,
) -> Result<(), String> {
    let local_owner = if require_agent {
        eliot_client::require_agent_identity(&data_dir)
            .map_err(|error| format!("{}: {}", error.code, error.message))?;
        false
    } else if require_attempt {
        // Codex may start the MCP transport while applying a revision. Its
        // first business call still authenticates against the Store.
        eliot_client::require_attempt_identity(&data_dir)
            .map_err(|error| format!("{}: {}", error.code, error.message))?;
        false
    } else {
        eliot_client::client_call(&data_dir, "api.identity", json!({}))
            .await
            .map_err(|error| format!("{}: {}", error.code, error.message))?["principal"]
            == "owner"
    };
    // Only an explicitly challenged ACP stdio bridge must prove live
    // authentication here. Other transports can start before revision ACK.
    let challenge = std::env::var("ELIOT_MCP_CHALLENGE")
        .ok()
        .filter(|_| require_attempt || require_agent);
    if challenge.is_some() {
        let identity = eliot_client::client_call(&data_dir, "api.identity", json!({}))
            .await
            .map_err(|_| "MCP bridge authentication failed")?;
        if identity["principal"] != "attempt"
            && (require_attempt || identity["principal"] != "agent")
        {
            return Err("MCP bridge principal mismatch".into());
        }
    }
    let handler = EliotMcpHandler {
        data_dir,
        remote_http: false,
        remote_credential: None,
        require_agent,
        agent_http: false,
        local_owner,
        session_lifetime: Arc::new(origin_auth::SessionLifetime::default()),
    };
    let (stdin, stdout) = rmcp::transport::io::stdio();
    let stdout = bounded_io::BoundedLineWriter::new(stdout, eliot_client::MAX_RPC_FRAME_BYTES);
    let transport = rmcp::transport::async_rw::AsyncRwTransport::new(stdin, stdout)
        .with_max_line_length(
            eliot_client::MAX_RPC_FRAME_BYTES.saturating_sub(MCP_RESPONSE_ENVELOPE_RESERVE_BYTES),
        );
    let service = rmcp::service::serve_server(handler, transport)
        .await
        .map_err(|_| "mcp stdio initialization failed".to_owned())?;
    if let Some(challenge) = challenge {
        let (port, nonce) = challenge.split_once(':').ok_or("invalid MCP challenge")?;
        let port = port.parse::<u16>().map_err(|_| "invalid MCP port")?;
        let credential = std::env::var(if require_attempt {
            "ELIOT_TASK_CREDENTIAL"
        } else {
            "ELIOT_AGENT_TOKEN"
        })
        .map_err(|_| "MCP credential unavailable")?;
        let receipt = eliot_plugin::acp::mcp::bridge_receipt(nonce, &credential)
            .map_err(|_| "MCP proof failed")?;
        let socket =
            std::net::UdpSocket::bind(("127.0.0.1", 0)).map_err(|_| "MCP proof socket failed")?;
        socket
            .send_to(&receipt, ("127.0.0.1", port))
            .map_err(|_| "MCP proof failed")?;
    }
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
    /// Local stdio authenticated as Owner at bootstrap.
    local_owner: bool,
    /// Marks requests received by the Access-protected origin.
    remote_http: bool,
    /// Supervisor credential for remote MCP RPC admission. It never enters
    /// serialized request data, logs, or MCP results.
    remote_credential: Option<Arc<str>>,
    /// Last SDK handler clone releases its actual session reservation.
    session_lifetime: Arc<origin_auth::SessionLifetime>,
}

impl ServerHandler for EliotMcpHandler {
    fn initialize(
        &self,
        request: rmcp::model::InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<rmcp::model::InitializeResult, McpError>> + MaybeSendFuture + '_
    {
        if self.remote_http {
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
        let config = ServerConfig::new(server_capabilities())
            .with_server_info(Implementation::new("eliot", env!("CARGO_PKG_VERSION")));
        if self.require_agent && !self.agent_http {
            let skill = eliot_plugin::skill::skill_body_path(&self.data_dir);
            config.with_instructions(format!(
                "{REQUIRE_AGENT_INSTRUCTIONS} For delegation, mail, claims or artifacts, read {}.",
                skill.display()
            ))
        } else if self.require_agent {
            config.with_instructions(REQUIRE_AGENT_INSTRUCTIONS)
        } else {
            config
        }
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<ListToolsResult, McpError>> + MaybeSendFuture + '_ {
        let mut tools = vec![
            search_tool_definition(),
            run_tool_definition(self.remote_http),
            read_tool_definition(),
        ];
        if self.local_owner {
            tools.push(task_edit_tool_definition());
        }
        std::future::ready(Ok(ListToolsResult::with_all_items(tools)))
    }

    fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<CallToolResponse, McpError>> + MaybeSendFuture + '_ {
        let data_dir = self.data_dir.clone();
        let request_id = serde_json::to_value(&context.id).unwrap_or(Value::Null);
        let remote = verified_remote(&context.extensions, Some(request_id.clone()));
        let http = self.remote_http;
        let remote_credential = self.remote_credential.clone();
        let require_agent = self.require_agent;
        let agent_http = self.agent_http;
        let field_edit = self.local_owner && request.name.as_ref() == TASK_EDIT_TOOL;
        let agent_identity = agent_http
            .then(|| context_agent_http_identity(&context))
            .flatten();
        let bound_stdio_response = !http && !agent_http;
        async move {
            let caller = if http {
                let (Some(remote), Some(credential)) =
                    (remote.as_ref(), remote_credential.as_deref())
                else {
                    return Err(McpError::invalid_request(
                        "verified HTTP identity is missing",
                        None,
                    ));
                };
                ToolCaller::Remote { remote, credential }
            } else if agent_http {
                ToolCaller::AgentHttp(agent_identity.as_ref())
            } else if require_agent {
                ToolCaller::InheritedAgent
            } else {
                ToolCaller::Local
            };
            let field_edit = field_edit && matches!(caller, ToolCaller::Local);
            if !field_edit && !matches!(request.name.as_ref(), SEARCH_TOOL | RUN_TOOL | READ_TOOL) {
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
                let result = search_methods(&data_dir, &parsed.query, caller).await;
                return match result {
                    Ok(value) => {
                        let response = CallToolResult::structured(value);
                        if bound_stdio_response && !mcp_response_fits(&response, &request_id) {
                            let error = eliot_core::Error::new(
                                ErrorCode::FrameTooLarge,
                                "method search response exceeded the frame limit",
                            );
                            Ok(CallToolResult::structured_error(mcp_error_value(
                                &error,
                                &request_id,
                                None,
                                true,
                            ))
                            .into())
                        } else {
                            Ok(response.into())
                        }
                    }
                    Err(error) => Ok(CallToolResult::structured_error(mcp_error_value(
                        &error,
                        &request_id,
                        None,
                        bound_stdio_response,
                    ))
                    .into()),
                };
            }
            if field_edit {
                let edit: TaskFieldEditArgs = serde_json::from_value(args)
                    .map_err(|_| McpError::invalid_params(INVALID_ARGS_MESSAGE, None))?;
                let id = edit
                    .id
                    .unwrap_or_else(|| ulid::Ulid::generate().to_string());
                let response = match prepare_task_field_edit(
                    &data_dir,
                    id.clone(),
                    edit.task_id,
                    edit.expected_rev,
                    edit.fields,
                )
                .await
                {
                    Ok(TaskFieldEditPreparation::Submit(edit)) => {
                        match client_call_checked(&data_dir, &edit, CheckedReplyShape::ObjectOrNull)
                            .await
                        {
                            Ok(reply) => Ok(reply),
                            Err(error) => {
                                read_field_edit_race(&data_dir, &edit, task_edit_call_error(error))
                                    .await
                            }
                        }
                    }
                    Ok(TaskFieldEditPreparation::Replayed(response)) => Ok(response),
                    Err(error) => {
                        return Ok(render_tool_outcome(
                            TaskEditRequest::METHOD,
                            Err(error),
                            &request_id,
                            None,
                            caller,
                        ));
                    }
                };
                let result = response.and_then(|reply| {
                    serde_json::to_value(reply).map_err(|_| {
                        eliot_client::unreadable_daemon_result(TaskEditRequest::METHOD)
                    })
                });
                return Ok(render_tool_outcome(
                    TaskEditRequest::METHOD,
                    result,
                    &request_id,
                    Some(&Value::String(id)),
                    caller,
                ));
            }
            let parsed: RunArgs = serde_json::from_value(args)
                .map_err(|_| McpError::invalid_params(INVALID_ARGS_MESSAGE, None))?;
            if parsed.command.trim().is_empty() {
                return Err(McpError::invalid_params(INVALID_ARGS_MESSAGE, None));
            }
            let read_only = request.name.as_ref() == READ_TOOL;
            let mut params_map = parsed.args;
            let output_id = if read_only {
                None
            } else {
                mutation_caller_id(&parsed.command, &mut params_map, caller)
            };
            let mut params = Value::Object(params_map);
            if !matches!(caller, ToolCaller::Remote { .. }) && !read_only {
                crate::bind_task_caller(&parsed.command, &mut params, Some(&context.meta));
            }
            if let Ok(encoded) = serde_json::to_string(&params)
                && encoded.len().saturating_add(1) > eliot_client::MAX_RPC_FRAME_BYTES
            {
                let error = eliot_core::Error::new(ErrorCode::FrameTooLarge, "frame_too_large");
                return Ok(CallToolResult::structured_error(mcp_error_value(
                    &error,
                    &request_id,
                    output_id.as_ref(),
                    bound_stdio_response,
                ))
                .into());
            }
            let result =
                authenticated_tool_call(&data_dir, &parsed.command, params, caller, read_only)
                    .await;
            Ok(render_tool_outcome(
                &parsed.command,
                result,
                &request_id,
                output_id.as_ref(),
                caller,
            ))
        }
    }
}

fn task_edit_call_error(error: CheckedCallError) -> eliot_core::Error {
    match error {
        CheckedCallError::Call(error) => error,
        CheckedCallError::Encode => {
            eliot_core::Error::new(ErrorCode::Internal, "Task edit could not be encoded")
        }
        CheckedCallError::Decode(_) | CheckedCallError::Reply(_) => {
            eliot_client::unreadable_daemon_result(TaskEditRequest::METHOD)
        }
    }
}

fn render_tool_outcome(
    method: &str,
    result: eliot_core::Result<Value>,
    request_id: &Value,
    output_id: Option<&Value>,
    caller: ToolCaller<'_>,
) -> CallToolResponse {
    let http = matches!(caller, ToolCaller::Remote { .. });
    let bound_stdio_response = matches!(caller, ToolCaller::Local | ToolCaller::InheritedAgent);
    match result {
        Ok(value) => {
            let output = success_output(method, &value, output_id, http);
            let response = CallToolResult::structured(output);
            if bound_stdio_response && !mcp_response_fits(&response, request_id) {
                let mutation_outcome = output_id.is_some();
                let error = eliot_core::Error::new(
                    if mutation_outcome {
                        ErrorCode::Unknown
                    } else {
                        ErrorCode::FrameTooLarge
                    },
                    if mutation_outcome {
                        "MCP response exceeded the frame limit after dispatch; read back using the same id"
                    } else {
                        "MCP response exceeded the frame limit"
                    },
                );
                let mut error_value = mcp_error_value(&error, request_id, output_id, true);
                if mutation_outcome
                    && let Some(receipt) = response
                        .structured_content
                        .as_ref()
                        .and_then(|output| bounded_receipt_state(&output["result"]))
                {
                    error_value["receipt"] = receipt;
                    if !mcp_error_response_fits(&error_value, request_id) {
                        error_value.as_object_mut().map(|map| map.remove("receipt"));
                    }
                }
                CallToolResult::structured_error(error_value).into()
            } else {
                response.into()
            }
        }
        Err(error) => {
            // A denied remote method and an unknown one must have the
            // same shape, even if only one declares a mutation ID.
            let caller_id = output_id.filter(|_| {
                !matches!(caller, ToolCaller::Remote { .. }) || error.code != ErrorCode::NotAllowed
            });
            CallToolResult::structured_error(mcp_error_value(
                &error,
                request_id,
                caller_id,
                bound_stdio_response,
            ))
            .into()
        }
    }
}

fn server_capabilities() -> ServerCapabilities {
    ServerCapabilities::builder().enable_tools().build()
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

/// Only local tools mint missing mutation ids. Remote callers supply their own.
fn mutation_caller_id(
    method: &str,
    params: &mut Map<String, Value>,
    caller: ToolCaller<'_>,
) -> Option<Value> {
    if !is_mutation_id_method(method) {
        return None;
    }
    match params.get("id") {
        Some(Value::String(id)) if id.len() <= eliot_core::limits::MAX_COMMAND_ID_BYTES => {
            return Some(Value::String(id.clone()));
        }
        Some(Value::Null) | None if !matches!(caller, ToolCaller::Remote { .. }) => {}
        _ => return None,
    }
    let id = ulid::Ulid::generate().to_string();
    params.insert("id".to_owned(), Value::String(id.clone()));
    Some(Value::String(id))
}

/// Preserve the underlying method result envelope and echo a mutation caller
/// id at top-level so the caller can retain it for exact readback.
fn success_output(method: &str, value: &Value, caller_id: Option<&Value>, http: bool) -> Value {
    let mut output = json!({"method": method, "result": value});
    if method == "api.help" && !http {
        let help = &mut output["result"];
        // Local MCP can mint an ID. Remote callers need to retain their own.
        if help.get("request_schema").is_none()
            && help["method"].as_str().is_some_and(is_mutation_id_method)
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
    require_bounded_response: bool,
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
            if require_bounded_response {
                let mut fallback = json!({
                    "code": error.code,
                    "message": "MCP error response exceeded the frame limit",
                });
                if let Some(id) = caller_id {
                    fallback["id"] = id.clone();
                }
                if mcp_error_response_fits(&fallback, request_id) {
                    return fallback;
                }
                // Stdio admission reserves enough room for this compact response.
                let mut minimal = json!({"code": error.code});
                if let Some(id) = caller_id {
                    minimal["id"] = id.clone();
                }
                return minimal;
            }
            return value;
        }
        budget /= 2;
    }
}

/// Check the complete encoded stdio response line (JSON-RPC envelope with
/// the echoed request id plus the duplicated error text) against the frame
/// bound, including the trailing newline.
fn mcp_error_response_fits(error_value: &Value, request_id: &Value) -> bool {
    mcp_response_fits(
        &CallToolResult::structured_error(error_value.clone()),
        request_id,
    )
}

fn mcp_response_fits(result: &CallToolResult, request_id: &Value) -> bool {
    #[derive(serde::Serialize)]
    struct Envelope<'a> {
        jsonrpc: &'static str,
        id: &'a Value,
        result: &'a CallToolResult,
    }
    let envelope = Envelope {
        jsonrpc: "2.0",
        id: request_id,
        result,
    };
    serde_json::to_vec(&envelope)
        .is_ok_and(|bytes| bytes.len().saturating_add(1) <= eliot_client::MAX_RPC_FRAME_BYTES)
}

/// Keep only a small, generic projection of state from a mutation receipt.
/// The full successful result may exceed the MCP frame limit, but a bounded
/// state field helps the caller choose the right same-id readback.
fn bounded_receipt_state(result: &Value) -> Option<Value> {
    let object = result.as_object()?;
    let mut state = Map::new();
    for field in ["state", "status", "outcome", "next_action"] {
        let Some(value) = object.get(field) else {
            continue;
        };
        if !value.is_null()
            && !value.is_object()
            && !value.is_array()
            && serde_json::to_vec(value)
                .is_ok_and(|encoded| encoded.len() <= MCP_RECEIPT_STATE_MAX_BYTES)
        {
            state.insert(field.to_owned(), value.clone());
        }
    }
    state.insert("daemon_returned".to_owned(), Value::Bool(true));
    if serde_json::to_vec(&state)
        .map_or(true, |encoded| encoded.len() > MCP_RECEIPT_STATE_MAX_BYTES)
    {
        state.retain(|key, _| key == "daemon_returned");
    }
    Some(Value::Object(state))
}

/// Fetch one bounded schema page through the same authenticated path as
/// `swarm_run`. The daemon checks both discovery rights and target visibility.
async fn search_methods(
    data_dir: &Path,
    query: &str,
    caller: ToolCaller<'_>,
) -> eliot_core::Result<Value> {
    let page = authenticated_tool_call(
        data_dir,
        "api.methods",
        json!({ "query": query, "limit": SEARCH_LIMIT, "full": true, "include_schemas": true }),
        caller,
        true,
    )
    .await?;
    let methods = page["methods"].as_array().ok_or_else(|| {
        eliot_core::Error::new(ErrorCode::Unknown, "method search response is invalid")
    })?;
    let found = methods
        .iter()
        .take(SEARCH_LIMIT)
        .map(|method| {
            let (Some(name), Some(arguments)) =
                (method["method"].as_str(), method.get("request_schema"))
            else {
                return Err(eliot_core::Error::new(
                    ErrorCode::Unknown,
                    "method search response is invalid",
                ));
            };
            Ok(json!({ "name": name, "summary": method["summary"], "arguments": arguments }))
        })
        .collect::<eliot_core::Result<Vec<_>>>()?;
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

#[derive(Clone, Copy)]
enum ToolCaller<'a> {
    Remote {
        remote: &'a eliot_core::RemoteCallContext,
        credential: &'a str,
    },
    AgentHttp(Option<&'a AgentHttpIdentity>),
    InheritedAgent,
    Local,
}

async fn authenticated_tool_call(
    data_dir: &Path,
    method: &str,
    params: Value,
    caller: ToolCaller<'_>,
    read_only: bool,
) -> eliot_core::Result<Value> {
    match caller {
        ToolCaller::Remote { remote, credential } => {
            eliot_client::client_call_with_remote_context(
                data_dir, credential, method, params, remote, read_only,
            )
            .await
        }
        ToolCaller::AgentHttp(Some(identity)) => {
            let call_id = ulid::Ulid::generate().to_string();
            eliot_client::client_call_with_explicit_agent_mcp_tool(
                data_dir,
                method,
                params,
                eliot_client::AgentMcpToolCall {
                    id: &call_id,
                    read_only,
                },
                &identity.agent_id,
                identity.generation,
                &identity.token,
            )
            .await
        }
        ToolCaller::AgentHttp(None) => Err(eliot_core::Error::new(
            ErrorCode::NotAllowed,
            "Agent MCP request identity is missing",
        )),
        ToolCaller::InheritedAgent => {
            let call_id = ulid::Ulid::generate().to_string();
            eliot_client::client_call_with_agent_mcp_tool(
                data_dir,
                method,
                params,
                eliot_client::AgentMcpToolCall {
                    id: &call_id,
                    read_only,
                },
            )
            .await
        }
        ToolCaller::Local if read_only => {
            eliot_client::client_call_read_only(data_dir, method, params).await
        }
        ToolCaller::Local => eliot_client::client_call(data_dir, method, params).await,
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

fn command_schema(description: &str) -> Arc<Map<String, Value>> {
    Arc::new(
        serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "command": { "type": "string", "description": description },
                "args": { "type": "object", "description": "Method arguments; authentication is inherited and cannot be overridden." }
            },
            "required": ["command", "args"],
            "additionalProperties": false
        }))
        .unwrap_or_default(),
    )
}

fn run_tool_definition(remote: bool) -> Tool {
    let schema = command_schema("Canonical registered Eliot method.");
    let description = if remote {
        REMOTE_RUN_DESCRIPTION
    } else {
        RUN_DESCRIPTION
    };
    // The tool can stop Tasks, contact providers, and submit new operations.
    Tool::new(RUN_TOOL, description, schema).with_annotations(
        ToolAnnotations::new()
            .read_only(false)
            .destructive(true)
            .idempotent(false)
            .open_world(true),
    )
}

fn read_tool_definition() -> Tool {
    let schema = command_schema("Canonical registered read-only Eliot method.");
    Tool::new(READ_TOOL, READ_DESCRIPTION, schema).with_annotations(
        ToolAnnotations::new()
            .read_only(true)
            .destructive(false)
            .open_world(false),
    )
}

fn task_edit_tool_definition() -> Tool {
    let schema = Arc::new(
        serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "id": { "type": "string", "description": "Optional mutation ID." },
                "task_id": { "type": "string" },
                "expected_rev": { "type": "integer", "minimum": 1, "description": "Optional revision precondition. Defaults to the revision read." },
                "fields": {
                    "type": "object",
                    "properties": {
                        "goal": { "type": "string", "description": "Replacement Goal." },
                        "add_criterion": { "type": "array", "items": { "type": "string" }, "description": "Criteria to append as id: text." },
                        "scope": { "type": "array", "items": { "type": "string" }, "description": "Replacement project-relative scope globs." },
                        "constraint": { "type": "array", "items": { "type": "string" }, "description": "Replacement constraints." }
                    },
                    "minProperties": 1,
                    "additionalProperties": false
                }
            },
            "required": ["task_id", "fields"],
            "additionalProperties": false
        }))
        .unwrap_or_default(),
    );
    Tool::new(
        TASK_EDIT_TOOL,
        "Edit selected Task fields at the revision read. A stale revision is refused. Submit once per intended edit.",
        schema,
    )
    .with_annotations(ToolAnnotations::new().read_only(false).destructive(true).idempotent(false).open_world(true))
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

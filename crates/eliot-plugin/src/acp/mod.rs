//! Shared ACP v1: JSON-RPC framing and request correlation over an owned
//! child, and the one ACP driver every ACP harness runs. A harness supplies
//! only its [`vendor::AcpVendor`].

pub mod env;
mod events;
mod frames;
pub mod hooks;
pub mod host;
pub mod mcp;
pub mod probe;
mod session;
mod task;
mod updates;
pub mod vendor;

/// The event families an ACP Runtime publishes.
pub use events::FAMILIES;

/// The driver-internal view of the ACP wire and transport types.
pub(crate) mod native {
    pub(crate) use super::frames::*;
    pub(crate) use super::updates::*;
    pub(crate) use super::{
        ConfigOption, InitializeResult, LoadSessionResult, SessionResult, prompt_params,
    };
}

use eliot_core::{Error, ErrorCode, Result, SecretPolicy, StderrSnapshot};
use serde::Serialize;
use serde_json::Value;
use tokio::time::{Instant, timeout_at};

use crate::{
    StderrView, harness_diagnostic,
    native_transport::{
        NativeLabels, NativeRpcError, NativeWriter, OutboundNotification, OutboundRequest,
        OutboundResponse, OutboundResult, PendingCalls, PendingGuard, encode_frame,
    },
};

/// ACP client for common JSON-RPC calls on a shared native transport.
#[derive(Clone)]
pub struct Client {
    writer: NativeWriter,
    pending: PendingCalls,
    stderr: StderrView,
    policy: SecretPolicy,
    labels: NativeLabels,
}

/// A request registered for response correlation before native I/O starts.
pub struct PreparedRequest {
    pub id: String,
    pub method: String,
    pub encoded: String,
}

impl Client {
    pub fn new(
        writer: NativeWriter,
        pending: PendingCalls,
        stderr: StderrView,
        policy: SecretPolicy,
        labels: NativeLabels,
    ) -> Self {
        Self {
            writer,
            pending,
            stderr,
            policy,
            labels,
        }
    }

    pub fn prepare_request(&self, method: &str, params: Value) -> Result<PreparedRequest> {
        if method.trim().is_empty() || !params.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "ACP call requires a method and object params",
            ));
        }
        let id = self.pending.mint_id()?;
        let encoded = encode_frame(
            self.labels.server,
            &OutboundRequest {
                jsonrpc: "2.0",
                id: id.clone(),
                method,
                params,
            },
        )?;
        Ok(PreparedRequest {
            id,
            method: method.to_owned(),
            encoded,
        })
    }

    pub fn register_response(&self, request: &PreparedRequest) -> PendingGuard {
        let (guard, _receiver) =
            self.pending
                .insert(request.id.clone(), &request.method, request.encoded.len());
        guard
    }

    pub async fn call(&self, method: &str, params: Value, deadline: Instant) -> Result<Value> {
        let PreparedRequest {
            id,
            method,
            encoded,
        } = self.prepare_request(method, params)?;
        let (_call_guard, response_rx) = self.pending.insert(id, &method, encoded.len());
        self.writer
            .send(encoded, deadline)
            .await
            .map_err(|error| self.diagnostic_error(error))
            .map_err(|error| dispatch_error(&method, error))?;
        timeout_at(deadline, response_rx)
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    format!("ACP {method} response is unknown"),
                )
            })?
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    format!("ACP {method} response channel closed"),
                )
            })?
    }

    pub async fn notify(
        &self,
        method: &str,
        params: Option<Value>,
        deadline: Instant,
    ) -> Result<()> {
        if method.trim().is_empty() || params.as_ref().is_some_and(|value| !value.is_object()) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "ACP notification has invalid method or params",
            ));
        }
        let encoded = encode_frame(
            self.labels.server,
            &OutboundNotification {
                jsonrpc: "2.0",
                method,
                params,
            },
        )?;
        self.send(encoded, deadline).await
    }

    pub async fn respond(&self, id: Value, result: Value, deadline: Instant) -> Result<()> {
        if !result.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "ACP response result must be an object",
            ));
        }
        let encoded = encode_frame(
            self.labels.server,
            &OutboundResult {
                jsonrpc: "2.0",
                id,
                result,
            },
        )?;
        self.send(encoded, deadline).await
    }

    pub async fn reject(
        &self,
        id: Value,
        method: &str,
        params: &Value,
        deadline: Instant,
    ) -> Result<()> {
        let (code, message) = if method.trim().is_empty() || !params.is_object() {
            (-32600, "unsupported native request envelope")
        } else {
            (-32601, "unsupported")
        };
        let encoded = encode_frame(
            self.labels.server,
            &OutboundResponse {
                jsonrpc: "2.0",
                id,
                error: NativeRpcError { code, message },
            },
        )?;
        self.send(encoded, deadline).await
    }

    pub fn stderr_snapshot(&self) -> StderrSnapshot {
        self.stderr.snapshot()
    }

    pub fn diagnostic_error(&self, error: Error) -> Error {
        harness_diagnostic(error, &self.policy, Some(self.stderr_snapshot()))
    }

    pub async fn send(&self, encoded: String, deadline: Instant) -> Result<()> {
        self.writer
            .send(encoded, deadline)
            .await
            .map_err(|error| self.diagnostic_error(error))
    }

    pub async fn shutdown_input(&self, deadline: Instant) -> Result<()> {
        self.writer
            .shutdown_input(deadline)
            .await
            .map_err(|error| self.diagnostic_error(error))
    }
}

/// ACP v1 initialize request fields shared by negotiated adapters.
#[derive(Serialize)]
pub struct InitializeParams<'a> {
    #[serde(rename = "protocolVersion")]
    pub protocol_version: u64,
    #[serde(rename = "clientCapabilities")]
    pub client_capabilities: Value,
    #[serde(rename = "clientInfo")]
    pub client_info: ClientInfo<'a>,
}

#[derive(Serialize)]
pub struct ClientInfo<'a> {
    pub name: &'a str,
    pub version: &'a str,
}

/// ACP initialize result. Authentication methods are intentionally omitted.
#[derive(Debug, serde::Deserialize)]
pub struct InitializeResult {
    #[serde(rename = "protocolVersion")]
    pub protocol_version: u64,
    #[serde(default, rename = "agentCapabilities")]
    pub agent_capabilities: Value,
    /// `agentInfo` (`name`, `title`, `version`), when the agent reports it.
    #[serde(default, rename = "agentInfo")]
    pub agent_info: Option<Value>,
}

impl InitializeResult {
    /// ACP v1 advertises session/load only through the top-level boolean.
    pub fn supports_load(&self) -> bool {
        self.agent_capabilities.get("loadSession") == Some(&Value::Bool(true))
    }

    /// ACP advertises session resume with an empty capability object.
    pub fn supports_resume(&self) -> bool {
        self.agent_capabilities
            .get("sessionCapabilities")
            .and_then(|capabilities| capabilities.get("resume"))
            .is_some_and(Value::is_object)
    }
}

#[derive(Debug, serde::Deserialize)]
pub struct ModeState {
    #[serde(rename = "currentModeId")]
    pub current_mode_id: String,
    #[serde(default, rename = "availableModes")]
    pub available_modes: Vec<SessionMode>,
}

#[derive(Debug, serde::Deserialize)]
pub struct SessionMode {
    pub id: String,
}

#[derive(Debug, serde::Deserialize)]
pub struct ConfigOption {
    pub id: String,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default, rename = "currentValue")]
    pub current_value: Value,
    #[serde(default)]
    pub options: Option<Value>,
}

impl ConfigOption {
    /// Flatten select options in their source order, retaining group labels.
    pub fn option_values(&self) -> Vec<(String, String)> {
        let mut values = Vec::new();
        let Some(options) = self.options.as_ref().and_then(Value::as_array) else {
            return values;
        };
        for entry in options {
            if let (Some(value), Some(name)) = (
                entry.get("value").and_then(Value::as_str),
                entry.get("name").and_then(Value::as_str),
            ) {
                values.push((value.to_owned(), name.to_owned()));
            } else if let Some(members) = entry.get("options").and_then(Value::as_array) {
                let group = entry.get("name").and_then(Value::as_str).unwrap_or("");
                for member in members {
                    if let (Some(value), Some(name)) = (
                        member.get("value").and_then(Value::as_str),
                        member.get("name").and_then(Value::as_str),
                    ) {
                        values.push((
                            value.to_owned(),
                            if group.is_empty() {
                                name.to_owned()
                            } else {
                                format!("{group}: {name}")
                            },
                        ));
                    }
                }
            }
        }
        values
    }

    pub fn current_value_str(&self) -> Option<&str> {
        self.current_value.as_str()
    }
}

#[derive(Debug, serde::Deserialize)]
pub struct SessionResult {
    #[serde(rename = "sessionId")]
    pub session_id: String,
    #[serde(default)]
    pub modes: Option<ModeState>,
    #[serde(default, rename = "configOptions")]
    pub config_options: Option<Vec<ConfigOption>>,
}

/// Common fields for an ACP `session/new` request.
#[derive(Serialize)]
pub struct SessionNewParams {
    pub cwd: Value,
    #[serde(rename = "mcpServers")]
    pub mcp_servers: Vec<Value>,
    #[serde(rename = "_meta", skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

/// Common fields for an ACP `session/load` request.
#[derive(Serialize)]
pub struct SessionLoadParams {
    pub cwd: Value,
    #[serde(rename = "mcpServers")]
    pub mcp_servers: Vec<Value>,
    #[serde(rename = "sessionId")]
    pub session_id: String,
    #[serde(rename = "_meta", skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

/// ACP session/resume request fields. The response does not replay history;
/// callers bind the exact retained session id from this request.
#[derive(Serialize)]
pub struct SessionResumeParams {
    pub cwd: Value,
    #[serde(rename = "mcpServers")]
    pub mcp_servers: Vec<Value>,
    #[serde(rename = "sessionId")]
    pub session_id: String,
    #[serde(rename = "_meta", skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

/// ACP `session/load` omits sessionId. The caller retains its correlated id.
#[derive(Debug, serde::Deserialize)]
pub struct LoadSessionResult {
    #[serde(default, rename = "sessionId")]
    pub session_id: Option<String>,
    #[serde(default)]
    pub modes: Option<ModeState>,
    #[serde(default, rename = "configOptions")]
    pub config_options: Option<Vec<ConfigOption>>,
}

/// A standalone image data URI in the input becomes an ACP image block.
/// Never interpret a path or fetch a URL on behalf of the sender.
pub(crate) fn prompt_params(session_id: &str, text: &str, images: bool) -> Value {
    use serde_json::json;
    let mut prompt = Vec::new();
    let mut start = 0;
    if images && text.contains("data:image/") {
        let mut end = 0;
        for line in text.split_inclusive('\n') {
            let offset = end;
            end += line.len();
            if let Some((mime, data)) = line
                .trim()
                .strip_prefix("data:")
                .and_then(|s| s.split_once(";base64,"))
                && mime.starts_with("image/")
                && !data.is_empty()
                && !data.contains(char::is_whitespace)
            {
                if start < offset {
                    prompt.push(json!({"type":"text","text":&text[start..offset]}));
                }
                prompt.push(json!({"type":"image","mimeType":mime,"data":data}));
                start = end;
            }
        }
    }
    if start < text.len() || prompt.is_empty() {
        prompt.push(json!({"type":"text","text":&text[start..]}));
    }
    json!({"sessionId":session_id,"prompt":prompt})
}

fn dispatch_error(method: &str, error: Error) -> Error {
    if error.code == ErrorCode::NativeNotDispatched {
        error
    } else {
        Error::new(
            ErrorCode::Unknown,
            format!("ACP {method} dispatch outcome is unknown"),
        )
    }
}

/// Encode one ACP value using the same bounded native framing as its writer.
pub fn encode<T: Serialize>(server: &'static str, message: &T) -> Result<String> {
    encode_frame(server, message)
}

#[cfg(test)]
mod initialize_capability_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn acp_v1_load_requires_the_top_level_boolean_without_affecting_resume() {
        for (capabilities, load, resume) in [
            (json!({}), false, false),
            (json!({"sessionCapabilities":{"load":{}}}), false, false),
            (
                json!({"loadSession":false,"sessionCapabilities":{"load":{}}}),
                false,
                false,
            ),
            (json!({"loadSession":"true"}), false, false),
            (json!({"loadSession":true}), true, false),
            (json!({"sessionCapabilities":{"resume":{}}}), false, true),
            (
                json!({"loadSession":true,"sessionCapabilities":{"resume":{}}}),
                true,
                true,
            ),
        ] {
            let init: InitializeResult = serde_json::from_value(json!({
                "protocolVersion":1, "agentCapabilities":capabilities,
            }))
            .unwrap();
            assert_eq!(init.supports_load(), load, "{capabilities}");
            assert_eq!(init.supports_resume(), resume, "{capabilities}");
        }
    }
}

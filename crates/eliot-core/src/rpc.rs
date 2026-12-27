//! Shared JSON-RPC envelopes.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Major version of the authenticated local daemon RPC contract.
pub const DAEMON_RPC_PROTOCOL: u64 = 1;
/// The unversioned envelope and endpoint record predate protocol negotiation.
pub const LEGACY_DAEMON_RPC_PROTOCOL: u64 = 1;
pub const DAEMON_RPC_PROTOCOL_FIELD: &str = "_rpc_protocol";
pub const DAEMON_RPC_INTENT_FIELD: &str = "_rpc_intent";

/// Private transport metadata, stripped before decoding or hashing the request.
pub fn task_caller_field(method: &str) -> Option<&'static str> {
    match method {
        "task.done" | "task.verdict" | "task.plan" | "task.blocked" => Some("_task_caller"),
        _ => None,
    }
}

/// Per-call intent in the local transport envelope, separate from credentials
/// and method parameters.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RpcIntent {
    Read,
    Write,
}

/// Older stdio bridges forwarded these methods from the read tool without
/// distinguishing them from a CLI call. Require a current client to opt in to
/// writing before any of them can be admitted.
pub fn requires_explicit_write_intent(method: &str) -> bool {
    matches!(
        method,
        "cleanup.plan" | "maintenance.run" | "daemon.panic_test"
    )
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct RpcRequest {
    pub jsonrpc: String,
    pub id: Value,
    pub method: String,
    #[serde(default = "crate::empty_object")]
    pub params: Value,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct RpcResponse {
    pub jsonrpc: String,
    pub id: Value,
    #[serde(flatten)]
    payload: ResponsePayload,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case", try_from = "ResponseFields")]
enum ResponsePayload {
    Result(Value),
    Error(RpcError),
}

#[derive(Deserialize)]
struct ResponseFields {
    #[serde(default, deserialize_with = "present")]
    result: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    error: Option<RpcError>,
}

// A present result may contain null. A present error must decode as an error.
fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

impl TryFrom<ResponseFields> for ResponsePayload {
    type Error = &'static str;

    fn try_from(fields: ResponseFields) -> Result<Self, &'static str> {
        match (fields.result, fields.error) {
            (Some(result), None) => Ok(Self::Result(result)),
            (None, Some(error)) => Ok(Self::Error(error)),
            _ => Err("response must contain exactly one result or error"),
        }
    }
}

impl RpcResponse {
    pub fn success(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            payload: ResponsePayload::Result(result),
        }
    }

    pub fn failure(id: Value, error: RpcError) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            payload: ResponsePayload::Error(error),
        }
    }

    pub fn into_result(self) -> Result<Value, RpcError> {
        match self.payload {
            ResponsePayload::Result(result) => Ok(result),
            ResponsePayload::Error(error) => Err(error),
        }
    }

    pub fn error_mut(&mut self) -> Option<&mut RpcError> {
        match &mut self.payload {
            ResponsePayload::Result(_) => None,
            ResponsePayload::Error(error) => Some(error),
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

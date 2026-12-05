//! Codex native transport: labels and error mapping over the shared client.
//!
//! The stdio NDJSON JSON-RPC transport lives in
//! [`eliot_plugin::native_stdio`]; this module only binds the Codex host
//! labels, the Codex response-error mapping (every native request error proves
//! non-admission), and the stderr regression test.

use super::WORKSPACE_ROUTING_TIMEOUT_LOCATION;
use eliot_core::ErrorCode;
use eliot_core::{Error, FailureOrigin, Result};
use eliot_plugin::native_stdio::{
    NativeJsonRpcErrorBody, NativeStdioConfig, StdioClient, StdioProcess,
};
use serde_json::Value;

#[derive(Clone, Debug)]
pub(crate) struct CodexStdioConfig;

impl NativeStdioConfig for CodexStdioConfig {
    const SERVER: &'static str = "Codex app-server";
    const SHORT: &'static str = "Codex";
    const ID_PREFIX: &'static str = "codex";
    /// Inbound methods the Codex host can legitimately send: the
    /// notifications the event task consumes plus the three server-request
    /// families Eliot answers (`events.rs`, `native/requests.rs`).
    /// Oversized-frame diagnosis records only these exact names.
    const OVERSIZED_KNOWN_METHODS: &'static [&'static str] = &[
        "turn/started",
        "turn/completed",
        "model/rerouted",
        "item/started",
        "item/completed",
        "serverRequest/resolved",
        "thread/started",
        "thread/tokenUsage/updated",
        "error",
        "item/commandExecution/requestApproval",
        "item/fileChange/requestApproval",
        "item/tool/requestUserInput",
    ];

    fn map_response_error(error: NativeJsonRpcErrorBody) -> Result<Value> {
        if error.code == -32603 && error.message == "workspace routing discovery timed out" {
            return Err(Error::new(ErrorCode::NativeRejected, error.message)
                .with_received_rpc_code(error.code)
                .with_where(WORKSPACE_ROUTING_TIMEOUT_LOCATION)
                .with_origin(FailureOrigin::Provider, "Codex JSON-RPC -32603"));
        }
        let location = if error.code == -32601 {
            "plugin.codex.native.response.method_not_found"
        } else {
            "plugin.codex.native.response"
        };
        Err(Error::new(ErrorCode::NativeRejected, error.message)
            .with_where(location)
            .with_origin(
                eliot_core::FailureOrigin::Harness,
                "native JSON-RPC refusal; no structured upstream error",
            ))
    }

    /// These installed 0.167.1 item deltas are high-volume but intentionally
    /// outside the normalized event projection. Skip them before the bounded
    /// queue; unrecognized methods still reach the event task for diagnostics.
    fn consumes_notification(method: &str) -> bool {
        !matches!(
            method,
            "item/commandExecution/outputDelta"
                | "item/fileChange/outputDelta"
                | "item/plan/delta"
                | "item/reasoning/summaryPartAdded"
                | "item/reasoning/summaryTextDelta"
                | "item/reasoning/textDelta"
        )
    }

    fn best_effort_notification(method: &str) -> bool {
        method == "item/agentMessage/delta"
    }
}

pub(crate) type NativeClient = StdioClient<CodexStdioConfig>;
pub(crate) type NativeProcess = StdioProcess<CodexStdioConfig>;
pub(crate) use eliot_plugin::native_stdio::{NativeFrame, NativeLaunch, StreamState};

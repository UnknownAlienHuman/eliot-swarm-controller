//! Muse native transport: labels and error mapping over the shared client.
//!
//! The stdio NDJSON JSON-RPC transport lives in
//! [`eliot_plugin::native_stdio`]; this module only binds the Muse host
//! labels, the Muse response-error mapping (only pre-admission/validation
//! errors prove non-admission), and the stderr regression test.

use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use eliot_plugin::native_lifecycle::CancellationProof;
use eliot_plugin::native_stdio::{
    NativeJsonRpcErrorBody as SharedErrorBody, NativeStdioConfig, StdioClient, StdioProcess,
};
use serde_json::Value;

use crate::native::types::{NativeTurnCancelParams, NativeTurnCancelResult, is_not_admitted};
use tokio::time::Instant;

#[derive(Clone, Debug)]
pub(crate) struct MuseStdioConfig;

impl MuseStdioConfig {
    const NATIVE_ERROR_PREFIX: &'static str = "Muse request error ";
    const NATIVE_ERROR_SUFFIX: &'static str = " left its write outcome uncertain";
}

/// The numeric native JSON-RPC error code carried by an uncertain-call error,
/// when the error is a native error response (transport failures and timeouts
/// carry none). Integers only: the native message itself is never surfaced.
pub(crate) fn native_error_code(error: &Error) -> Option<i64> {
    error
        .message
        .strip_prefix(MuseStdioConfig::NATIVE_ERROR_PREFIX)?
        .strip_suffix(MuseStdioConfig::NATIVE_ERROR_SUFFIX)?
        .parse()
        .ok()
}

impl NativeStdioConfig for MuseStdioConfig {
    const SERVER: &'static str = "Muse session host";
    const SHORT: &'static str = "Muse";
    const ID_PREFIX: &'static str = "muse";
    /// Inbound methods the Muse host can legitimately send: the
    /// notifications the event task consumes plus the two server-request
    /// families Eliot answers (`events.rs`, `native/requests.rs`).
    /// Oversized-frame diagnosis records only these exact names.
    const OVERSIZED_KNOWN_METHODS: &'static [&'static str] = &[
        "turn/started",
        "turn/modelAttemptStarted",
        "turn/modelRetryScheduled",
        "turn/completed",
        "turn/toolBatchSubmitted",
        "turn/foregroundCompleted",
        "item/started",
        "item/updated",
        "item/completed",
        "item/delta",
        "approval/resolved",
        "approval/updated",
        "userInput/settled",
        "session/started",
        "session/closed",
        "session/viewHealthChanged",
        "session/reasoningEffortChanged",
        "session/tokenUsage",
        "session/contextUsage",
        "session/todoListChanged",
        "session/statusChanged",
        "session/branchChanged",
        "usage/changed",
        "log/record",
        "view/gap",
        "approval/request",
        "userInput/request",
    ];

    /// Installed 1.4.25 streaming notifications outside the normalized
    /// event projection, skipped before the bounded queue. `item/delta`
    /// (per-token appends; the authoritative terminal `item/completed`
    /// carries every committed fact) and `turn/toolBatchSubmitted`
    /// (scheduling signal; the submitted calls arrive as `item/started`)
    /// are explicitly ignored by the event task, so a token burst must not
    /// fence exact lifecycle facts (`turn/completed`, approvals) behind
    /// the lossy latch. Neither feeds progress pulses on its own: deltas
    /// carry no turn binding, and every batch is followed by pulsing
    /// `item/started` frames.
    fn consumes_notification(method: &str) -> bool {
        !matches!(method, "item/delta" | "turn/toolBatchSubmitted")
    }

    fn map_response_error(error: SharedErrorBody) -> Result<Value> {
        // Schema errors table: only pre-admission/validation errors prove the
        // command was not admitted. Anything else — `interrupted`/`cancelled`,
        // `-32603` internal, all other MSP kinds, unknown codes — leaves an
        // admitted write unruled-out, so it is unknown, never rejected.
        if is_not_admitted(error.code) {
            let location = if error.code == -32601 {
                "plugin.muse.native.response.method_not_found"
            } else {
                "plugin.muse.native.response"
            };
            Err(Error::new(ErrorCode::NativeRejected, error.message)
                .with_where(location)
                .with_origin(
                    eliot_core::FailureOrigin::Harness,
                    format!("MSP pre-admission refusal (native code {})", error.code),
                ))
        } else {
            Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "{}{}{}",
                    MuseStdioConfig::NATIVE_ERROR_PREFIX,
                    error.code,
                    MuseStdioConfig::NATIVE_ERROR_SUFFIX,
                ),
            )
            .with_where("plugin.muse.native.response")
            .with_origin(
                eliot_core::FailureOrigin::Harness,
                "MSP native error; upstream error class absent",
            ))
        }
    }
}

pub(crate) type NativeClient = StdioClient<MuseStdioConfig>;
pub(crate) type NativeProcess = StdioProcess<MuseStdioConfig>;
pub(crate) use eliot_plugin::native_stdio::{NativeFrame, NativeLaunch, StreamState};

/// An exact cancellation acknowledgement proves admission only.
pub(crate) async fn cancel_exact_turn(
    native: &NativeClient,
    session: &str,
    turn: &str,
    deadline: Instant,
) -> CancellationProof {
    let command_id = crate::host::new_command_id();
    let params = NativeTurnCancelParams {
        command_id: command_id.clone(),
        session_id: session.to_owned(),
        turn_id: Some(turn.to_owned()),
    };
    let Ok(params) = serde_json::to_value(params) else {
        return CancellationProof::Unconfirmed;
    };
    let Ok(reply) = native.call("turn/cancel", params, deadline).await else {
        return CancellationProof::Unconfirmed;
    };
    if serde_json::from_value::<NativeTurnCancelResult>(reply).is_ok_and(|ack| {
        ack.command_id == command_id && ack.turn_id == turn && ack.status == "accepted"
    }) {
        CancellationProof::Accepted
    } else {
        CancellationProof::Unconfirmed
    }
}

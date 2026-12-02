//! Claude native transport: stream-json framing over the shared child transport.
//!
//! Unlike the JSON-RPC hosts, `claude -p` speaks plain typed NDJSON records.
//! `control_request` writes correlate with `control_response` records by
//! `request_id`; every other record flows to the event task. Process,
//! stderr and drain semantics are the shared
//! [`eliot_plugin::native_transport`] ones: continuous stderr drainage with a
//! redacted 16 KiB tail, a 1 MiB frame bound, and output drained before any
//! loss conclusion.

use eliot_core::ErrorCode;
use std::process::ExitStatus;

use serde_json::Value;
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, timeout_at},
};

use eliot_core::{Error, Result, SecretPolicy, StderrSnapshot};
use eliot_plugin::{
    StderrView,
    native_transport::{
        NativeChild, NativeLabels, NativeLaunch, NativeWriter, PendingCalls, PumpAction, PumpMode,
        StreamState, encode_frame, spawn_pumped,
    },
};

use crate::native::types::{
    ControlResponse, HookCallbackResponse, OutboundControlError, OutboundControlErrorBody,
    OutboundControlRequest, OutboundControlResponse, OutboundControlResponseBody,
    OutboundUserInput, PermissionResult,
};

const LABELS: NativeLabels = NativeLabels {
    windows_detached_stdio: true,
    short: "Claude",
    server: "Claude",
};
const ID_PREFIX: &str = "claude";

/// Claude speaks stream-json records keyed by `type`, never JSON-RPC
/// `method`/`id`: no inbound method name is legitimate, so oversized-frame
/// diagnosis omits the method and keeps only the kind and length.
const OVERSIZED_KNOWN_METHODS: &[&str] = &[];

/// One non-response stream record for the event task.
pub(crate) enum ClaudeFrame {
    Record(Value),
    Preview { record: Value, gap: bool },
}

#[derive(Clone)]
pub(crate) struct ClaudeClient {
    writer: NativeWriter,
    pending: PendingCalls,
    stderr: StderrView,
    policy: SecretPolicy,
}

pub(crate) struct ClaudeProcess {
    pub transport: NativeChild,
    client: ClaudeClient,
    frames: Option<mpsc::Receiver<ClaudeFrame>>,
    stream: watch::Receiver<StreamState>,
}

impl ClaudeProcess {
    pub async fn spawn(launch: NativeLaunch, policy: SecretPolicy) -> Result<Self> {
        // Claude stream-json has no shared JSON-RPC reply channel, so applying
        // backpressure preserves ordered records without blocking reply routing.
        let (transport, pending, frame_rx, stream_rx) = spawn_pumped(
            launch,
            policy.clone(),
            LABELS,
            ID_PREFIX,
            PumpMode::LosslessBackpressure,
            OVERSIZED_KNOWN_METHODS,
            classify_claude_frame,
            None,
            None,
        )
        .await?;
        let client = ClaudeClient {
            writer: transport.writer(),
            pending,
            stderr: transport.stderr_view(),
            policy,
        };

        Ok(Self {
            transport,
            client,
            frames: Some(frame_rx),
            stream: stream_rx,
        })
    }

    /// The actual CLI child PID; birth and custody are verified by the host.
    pub fn pid(&self) -> Option<u32> {
        self.transport.pid()
    }

    pub fn client(&self) -> ClaudeClient {
        self.client.clone()
    }

    pub fn take_frames(&mut self) -> Result<mpsc::Receiver<ClaudeFrame>> {
        self.frames.take().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Claude native event reader already has an owner",
            )
        })
    }

    pub fn stream_state(&self) -> watch::Receiver<StreamState> {
        self.stream.clone()
    }

    /// Wait for the single stdout reader to finish; a timeout leaves that same
    /// reader running so a later wait can observe its completion without reuse.
    pub async fn await_output_drained(&mut self, deadline: Instant) -> Result<()> {
        self.transport.await_output_drained(deadline).await
    }

    /// Close the owned CLI gracefully without falling back to a kill. The
    /// daemon's Job remains the sole force-custody path if this cannot be
    /// proven before the deadline.
    pub async fn close_gracefully(&mut self, deadline: Instant) -> Result<ExitStatus> {
        self.transport.close_gracefully(deadline, true).await
    }

    /// Drop stdin so `claude -p` sees EOF and exits, then kill that direct
    /// child by handle. The kill path only fires when the graceful close
    /// cannot be confirmed. Grandchildren are not touched here: the
    /// generation's named kill-on-close Job (Windows) or process group
    /// (Unix) reaps the rest.
    pub async fn terminate(&mut self, force: bool, deadline: Instant) -> Result<ExitStatus> {
        self.transport
            .terminate_dropping_input(force, deadline)
            .await
    }
}

impl ClaudeClient {
    /// Check the exact permission response before publishing the approval.
    /// `encode_frame` applies the shared native limit to the complete JSON
    /// record plus its terminating newline, so callers can reject an allow
    /// whose `updatedInput` cannot be echoed without changing the input.
    pub fn preflight_control_response(request_id: &str, result: PermissionResult) -> Result<()> {
        Self::encode_control_response(request_id, result).map(drop)
    }

    fn encode_control_response(request_id: &str, result: PermissionResult) -> Result<String> {
        encode_frame(
            LABELS.server,
            &OutboundControlResponse {
                kind: "control_response",
                response: OutboundControlResponseBody {
                    subtype: "success",
                    request_id: request_id.to_owned(),
                    response: result,
                },
            },
        )
    }

    /// One stdin `control_request` round trip. Only a `success` subtype proves
    /// the request ran; an `error` subtype, a lost reply and a closed stream
    /// all leave the outcome unknown, never rejected.
    pub async fn control(&self, subtype: &str, request: Value, deadline: Instant) -> Result<Value> {
        self.control_inner(subtype, request, deadline)
            .await
            .map_err(|error| self.diagnostic_error(error))
    }

    /// Answer one CLI `control_request` (a `can_use_tool` permission reply).
    /// There is no transport ack: a queued write is the delivery. It never
    /// touches the pending map — replies are responses, not requests.
    pub async fn respond_control(
        &self,
        request_id: &str,
        result: PermissionResult,
        deadline: Instant,
    ) -> Result<()> {
        if request_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude permission reply requires the exact native request id",
            ));
        }
        let encoded = Self::encode_control_response(request_id, result)?;
        self.write_encoded(encoded, deadline).await
    }

    /// Refuse one inbound control request at the protocol level. The native
    /// request id is exact and the `error` subtype avoids inventing a response
    /// shape for an unsupported request kind.
    pub async fn refuse_control(
        &self,
        request_id: &str,
        message: &str,
        deadline: Instant,
    ) -> Result<()> {
        if request_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude control refusal requires the exact native request id",
            ));
        }
        let encoded = encode_frame(
            LABELS.server,
            &OutboundControlError {
                kind: "control_response",
                response: OutboundControlErrorBody {
                    subtype: "error",
                    request_id: request_id.to_owned(),
                    error: message.to_owned(),
                },
            },
        )?;
        self.write_encoded(encoded, deadline).await
    }

    /// Answer one installed `hook_callback` request. Empty output is the
    /// native pass/no-override result; a context override is supplied only
    /// after the event task rechecks its exact callback and turn binding.
    /// Like permission replies, this stream has no native write ack: `Ok(())`
    /// means the correlated response was accepted by the owned writer.
    pub async fn respond_hook_callback(
        &self,
        request_id: &str,
        result: HookCallbackResponse,
        deadline: Instant,
    ) -> Result<()> {
        if request_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude hook reply requires the exact native request id",
            ));
        }
        let encoded = encode_frame(
            LABELS.server,
            &OutboundControlResponse {
                kind: "control_response",
                response: OutboundControlResponseBody {
                    subtype: "success",
                    request_id: request_id.to_owned(),
                    response: result,
                },
            },
        )?;
        self.write_encoded(encoded, deadline).await
    }

    /// One stdin `user` record. There is no transport ack: a queued write is
    /// the dispatch, and the exact turn association arrives separately as
    /// `command_lifecycle` on the stream.
    pub async fn send_user(&self, input: OutboundUserInput, deadline: Instant) -> Result<()> {
        if input.uuid.trim().is_empty() || input.session_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude user input requires the exact session and turn uuids",
            ));
        }
        let encoded = encode_frame(LABELS.server, &input)?;
        self.write_encoded(encoded, deadline).await
    }

    pub async fn shutdown_input(&self, deadline: Instant) -> Result<()> {
        self.writer
            .shutdown_input(deadline)
            .await
            .map_err(|error| self.diagnostic_error(error))
    }

    /// True once the owned CLI waiter finished and fenced input.
    /// Conservative unavailability only; it does NOT prove an OS exit.
    pub(crate) fn process_unavailable(&self) -> bool {
        self.writer.process_unavailable()
    }

    pub fn stderr_snapshot(&self) -> StderrSnapshot {
        self.stderr.snapshot()
    }

    pub fn diagnostic_error(&self, mut error: Error) -> Error {
        if error.origin.is_none() && error.code == ErrorCode::NativeRejected {
            error = error
                .with_where("plugin.claude.native.response")
                .with_origin(
                    eliot_core::FailureOrigin::Harness,
                    "native control refusal without structured upstream evidence",
                );
        }
        eliot_plugin::harness_diagnostic(error, &self.policy, Some(self.stderr_snapshot()))
    }

    async fn control_inner(
        &self,
        subtype: &str,
        mut request: Value,
        deadline: Instant,
    ) -> Result<Value> {
        if subtype.trim().is_empty() || !request.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude control requires a subtype and object request",
            ));
        }
        if let Some(object) = request.as_object_mut() {
            object.insert("subtype".to_owned(), Value::String(subtype.to_owned()));
        }
        let id = self.pending.mint_id()?;
        let encoded = encode_frame(
            LABELS.server,
            &OutboundControlRequest {
                kind: "control_request",
                request_id: id.clone(),
                request,
            },
        )?;

        let (_guard, response_rx) = self.pending.insert(id, subtype, encoded.len());
        if let Err(error) = self.write_encoded(encoded, deadline).await {
            if error.code == ErrorCode::NativeNotDispatched {
                return Err(error);
            }
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("Claude {subtype} dispatch outcome is unknown"),
            ));
        }
        timeout_at(deadline, response_rx)
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    format!("Claude {subtype} response is unknown"),
                )
            })?
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    format!("Claude {subtype} response channel closed"),
                )
            })?
            .map_err(|error| classify_control_error(subtype, error))
    }

    async fn write_encoded(&self, encoded: String, deadline: Instant) -> Result<()> {
        self.writer
            .send(encoded, deadline)
            .await
            .map_err(|error| self.diagnostic_error(error))
    }
}

fn classify_control_error(subtype: &str, error: Error) -> Error {
    // The installed CLI emits these validation messages before changing its
    // model. A generic error can follow a partial effect or a pending switch.
    let message = error.message.as_str();
    if subtype == "set_model"
        && error.code == ErrorCode::NativeControlError
        && (message == "set_model: model must be a string"
            || message.starts_with("Unable to validate model: ")
            || message.strip_prefix("Model '").is_some_and(|detail| {
                detail.ends_with("' not found")
                    || detail.ends_with("' isn't available for your account")
            })
            || error
                .message
                .strip_prefix("Model \"")
                .is_some_and(|message| {
                    message.contains("\" is not a recognized model id.")
                        || message.contains("\" is restricted by your organization's settings.")
                }))
    {
        error.with_code(ErrorCode::NativeRejected)
    } else {
        error.with_code(ErrorCode::Unknown)
    }
}

fn classify_claude_frame(value: Value) -> PumpAction<ClaudeFrame> {
    let Some(kind) = value.get("type").and_then(Value::as_str) else {
        return PumpAction::Malformed("Claude stream record omitted its type".to_owned());
    };
    if kind == "control_response" {
        let response: ControlResponse = match serde_json::from_value(value) {
            Ok(response) => response,
            Err(_) => {
                return PumpAction::Malformed(
                    "Claude control_response did not match its envelope".to_owned(),
                );
            }
        };
        let result = match response.response.subtype.as_str() {
            "success" => Ok(response.response.response.unwrap_or(Value::Null)),
            "error" => Err(Error::new(
                ErrorCode::NativeControlError,
                response
                    .response
                    .error
                    .as_ref()
                    .and_then(Value::as_str)
                    .filter(|message| !message.trim().is_empty())
                    .unwrap_or("Claude control refused without an error description"),
            )),
            _ => Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "Claude control {} left its outcome uncertain",
                    response.response.subtype
                ),
            )),
        };
        return PumpAction::Route {
            key: response.response.request_id,
            result,
        };
    }
    if kind == "stream_event" {
        return PumpAction::BestEffort(Box::new(move |gap| ClaudeFrame::Preview {
            record: value,
            gap,
        }));
    }
    PumpAction::Emit(ClaudeFrame::Record(value))
}

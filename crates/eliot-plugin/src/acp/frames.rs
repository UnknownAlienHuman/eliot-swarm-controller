//! ACP native transport over the shared child transport.
//!
//! The process, pump and correlation machinery live in
//! [`crate::native_transport`]; this module is the ACP framing on
//! top, following the Claude plugin's custom-client precedent instead of
//! the shared JSON-RPC client. The one protocol-specific piece is the
//! **fenced prompt call**: a `session/prompt` response is the turn's
//! terminal fact, so it must be processed behind every `session/update`
//! that preceded it on the wire. A normal correlated reply would route
//! straight to the awaiting task and could settle the turn before queued
//! updates are consumed (dropping pending text and misattributing late
//! chunks). Fenced replies therefore re-enter the ordered frame channel
//! as [`AcpFrame::PromptResponse`] and are consumed by the same event
//! task, in wire order. The bounded event queue applies backpressure under
//! normal pressure, so the ordered fence remains exact; its existing process
//! exit deadline still bounds shutdown drain. Ordinary correlated replies
//! route directly without waiting on that queue.

use std::{
    collections::HashMap,
    process::ExitStatus,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use crate::{
    acp::Client as AcpClient,
    native_transport::{
        NativeChild, NativeFrameReceiver, NativeLaunch, NativeStreamFault, PendingGuard,
        PumpAction, PumpMode, spawn_pumped,
    },
};
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use serde_json::Value;
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};

pub(crate) use crate::native_transport::StreamState;

/// Which ordered fence a fenced reply belongs to. Load and resume share the
/// session-restore fence; neither can be mistaken for a prompt terminal.
pub(crate) enum FencedKind {
    Prompt,
    Steer(String, tokio::sync::oneshot::Sender<Option<bool>>),
    Load,
    StopBarrier,
}

/// One ACP stream record for the event task, in wire order.
#[derive(Debug)]
pub(crate) enum AcpFrame {
    OversizedUpdate(crate::native_transport::OversizedFrame),
    /// Ordered record-local fault, behind every retained pre-fault frame.
    StreamFault(NativeStreamFault),
    /// A `session/update` notification body.
    Update(Value),
    /// A valid, unfamiliar JSON-RPC notification without a response id.
    UnclassifiedNotification {
        method: String,
        params: Option<Value>,
    },
    /// The terminal reply of a fenced `session/prompt` call.
    PromptResponse(Result<Value>, Option<Value>),
    SteerResponse(
        String,
        tokio::sync::oneshot::Sender<Option<bool>>,
        Result<Value>,
    ),
    /// The reply of a fenced `session/load` or `session/resume` call.
    /// Updates before it are consumed by the session-restore event fence.
    LoadResponse {
        request_id: String,
        result: Result<Value>,
    },
    /// Ordered read-only barrier after an Antigravity `Stop` hook.
    StopBarrierResponse {
        request_id: String,
        result: Result<Value>,
    },
    /// An agent-to-client request (permission, terminal, fs, elicitation).
    ServerRequest {
        id: Value,
        method: String,
        params: Value,
    },
}

/// RAII registration for one fenced prompt call. Exactly one owner (the
/// event state) holds it from dispatch until the terminal frame,
/// expiry, stream loss, or drop retires it; dropping removes both the
/// pending-map entry (via [`PendingGuard`]) and the fenced id. Never
/// `mem::forget`-ed: the reply channel receiver is dropped at dispatch
/// because the reply travels as an ordered frame instead.
pub(crate) struct FencedGuard {
    /// Held for its `Drop` only: removes the pending-map entry.
    _guard: PendingGuard,
    fenced: Arc<StdMutex<HashMap<String, FencedKind>>>,
    id: String,
}

/// A locally registered fenced call whose native write has not started.
/// The caller can arm the corresponding event state with `request_id`
/// before dispatching it.
pub(crate) struct PreparedFencedCall {
    write: FencedWrite,
    registration: FencedGuard,
}

pub(crate) struct FencedWrite {
    id: String,
    method: String,
    encoded: String,
}

impl PreparedFencedCall {
    pub fn request_id(&self) -> &str {
        &self.write.id
    }

    pub fn split(self) -> (FencedWrite, FencedGuard) {
        (self.write, self.registration)
    }
}

impl Drop for FencedGuard {
    fn drop(&mut self) {
        self.fenced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

#[derive(Clone)]
pub(crate) struct AcpChannel {
    acp: AcpClient,
    fenced: Arc<StdMutex<HashMap<String, FencedKind>>>,
}

pub(crate) struct AcpProcess {
    pub transport: NativeChild,
    client: AcpChannel,
    frames: Option<NativeFrameReceiver<AcpFrame>>,
    stream: watch::Receiver<StreamState>,
}

/// ACP methods owned by this adapter plus methods that may be named in an
/// oversized-frame diagnostic. Other valid notifications are classified as
/// unclassified observations; agent-to-client requests are still rejected.
const OVERSIZED_KNOWN_METHODS: &[&str] = &[
    "initialize",
    "session/new",
    "session/load",
    "session/resume",
    "session/prompt",
    "session/update",
    "session/cancel",
    "session/close",
];

impl AcpProcess {
    pub async fn spawn(launch: NativeLaunch, policy: SecretPolicy) -> Result<Self> {
        let fenced = Arc::new(StdMutex::new(HashMap::new()));
        let fenced_classify = Arc::clone(&fenced);
        // Ordered ACP events and fenced terminal replies share this bounded
        // queue. Backpressure preserves their order under normal pressure
        // while retaining the one-frame pump bound and exit-drain deadline.
        // Ordinary correlated replies bypass the queue through
        // PendingCalls::route.
        let (transport, pending, frame_rx, stream_rx) = spawn_pumped(
            launch,
            policy.clone(),
            super::vendor::vendor().labels,
            super::vendor::vendor().id_prefix,
            PumpMode::LosslessBackpressure,
            OVERSIZED_KNOWN_METHODS,
            move |value| classify_frame(value, &fenced_classify),
            Some(AcpFrame::StreamFault),
            Some(("session/update", AcpFrame::OversizedUpdate)),
        )
        .await?;
        let client = AcpChannel {
            acp: AcpClient::new(
                transport.writer(),
                pending,
                transport.stderr_view(),
                policy,
                super::vendor::vendor().labels,
            ),
            fenced,
        };
        Ok(Self {
            transport,
            client,
            frames: Some(frame_rx),
            stream: stream_rx,
        })
    }

    /// The actual ACP child PID; birth and custody are verified by the host.
    pub fn pid(&self) -> Option<u32> {
        self.transport.pid()
    }

    pub fn client(&self) -> AcpChannel {
        self.client.clone()
    }

    pub fn take_frames(&mut self) -> Result<NativeFrameReceiver<AcpFrame>> {
        self.frames.take().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                format!(
                    "{} native event reader already has an owner",
                    super::vendor::label()
                ),
            )
        })
    }

    pub fn stream_state(&self) -> watch::Receiver<StreamState> {
        self.stream.clone()
    }

    /// Close the owned ACP process gracefully without falling back to a kill.
    /// The daemon's Job remains the sole force-custody path if this cannot be
    /// proven before the deadline.
    pub async fn close_gracefully(&mut self, deadline: Instant) -> Result<ExitStatus> {
        let close = (Instant::now() + Duration::from_millis(500)).min(deadline);
        let _ = self.transport.writer().shutdown_input(close).await;
        timeout_at(deadline, self.transport.wait_for_process_exit())
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "{} graceful process exit could not be confirmed",
                        super::vendor::label()
                    ),
                )
            })?
    }

    pub async fn drain_output(&mut self, deadline: Instant) -> Result<()> {
        let result = self.transport.await_output_drained(deadline).await;
        if matches!(
            *self.stream.borrow(),
            StreamState::Malformed(NativeStreamFault::FrameOversized(_))
        ) {
            // The ordered event owner retains the gap and interrupts the turn before
            // the session can end. This fault alone cannot undo observed exit.
            return Ok(());
        }
        result
    }
}

impl AcpChannel {
    pub(crate) async fn shutdown_input(&self, deadline: Instant) -> Result<()> {
        self.acp.shutdown_input(deadline).await
    }

    /// One correlated ACP request/response round trip.
    pub async fn call(&self, method: &str, params: Value, deadline: Instant) -> Result<Value> {
        self.acp.call(method, params, deadline).await
    }

    /// One ACP notification (no reply is expected or awaited).
    pub async fn notify(
        &self,
        method: &str,
        params: Option<Value>,
        deadline: Instant,
    ) -> Result<()> {
        self.acp.notify(method, params, deadline).await
    }

    /// Reserve the exact request id and its ordered response route without
    /// writing to the native process. Load callers use this to arm the
    /// event-state filter before any `session/load` I/O.
    pub fn prepare_fenced(
        &self,
        method: &str,
        params: Value,
        kind: FencedKind,
    ) -> Result<PreparedFencedCall> {
        let request = self.acp.prepare_request(method, params)?;
        let id = request.id.clone();
        self.fenced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone(), kind);
        let guard = self.acp.register_response(&request);
        let registration = FencedGuard {
            _guard: guard,
            fenced: Arc::clone(&self.fenced),
            id: id.clone(),
        };
        Ok(PreparedFencedCall {
            write: FencedWrite {
                id,
                method: method.to_owned(),
                encoded: request.encoded,
            },
            registration,
        })
    }

    /// Start a previously registered fenced call's native write.
    pub async fn dispatch_fenced(
        &self,
        prepared: PreparedFencedCall,
        deadline: Instant,
    ) -> Result<(String, FencedGuard)> {
        let (write, registration) = prepared.split();
        self.dispatch_fenced_write(write, deadline)
            .await
            .map(|id| (id, registration))
    }

    /// Dispatch after the event owner has taken the registration, so a
    /// slow commit cannot delay the send acknowledgement or retire its fence.
    pub async fn dispatch_fenced_write(
        &self,
        write: FencedWrite,
        deadline: Instant,
    ) -> Result<String> {
        let FencedWrite {
            id,
            method,
            encoded,
        } = write;
        match self.acp.send(encoded, deadline).await {
            Ok(()) => Ok(id),
            Err(error) => {
                if error.code == ErrorCode::NativeNotDispatched {
                    return Err(error);
                }
                Err(Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "{} {method} dispatch outcome is unknown",
                        super::vendor::label()
                    ),
                ))
            }
        }
    }

    /// Answer one agent-to-client request with a success result. Used only
    /// for permission and elicitation outcomes decided by an explicit
    /// owner/manager reply or a cancelling interrupt/stop — never
    /// auto-answered. The id is written verbatim: JSON-RPC ids are not
    /// necessarily strings.
    pub async fn respond(&self, id: Value, result: Value, deadline: Instant) -> Result<()> {
        self.acp.respond(id, result, deadline).await
    }

    /// Reject one agent-to-client request as unsupported. Filesystem and
    /// terminal requests stay on this path: `initialize` advertises no
    /// such capability, so the server must not send them and every such
    /// request is an explicit rejection, never an auto-approval.
    /// `session/request_permission` no longer uses this path: it bridges
    /// to an explicit owner/manager decision instead.
    pub async fn reject_unsupported_request(
        &self,
        id: Value,
        method: &str,
        params: &Value,
        deadline: Instant,
    ) -> Result<()> {
        self.acp.reject(id, method, params, deadline).await
    }

    pub fn diagnostic_error(&self, error: Error) -> Error {
        self.acp.diagnostic_error(error)
    }
}

/// Map a native JSON-RPC error body to a call outcome: standard validation
/// errors prove non-admission; anything else leaves an admitted write
/// unruled-out and stays unknown. The message is never surfaced.
fn map_response_error(code: i64, message: String) -> Result<Value> {
    if matches!(code, -32602..=-32600) {
        Err(Error::new(ErrorCode::NativeRejected, message)
            .with_where(super::vendor::site("native.response"))
            .with_origin(
                eliot_core::FailureOrigin::Harness,
                "ACP validation refusal; no documented upstream error shape",
            ))
    } else {
        Err(Error::new(
            ErrorCode::Unknown,
            format!(
                "{} ACP call failed with native code {code}",
                super::vendor::label()
            ),
        )
        .with_where(super::vendor::site("native.response"))
        .with_origin(
            eliot_core::FailureOrigin::Harness,
            "native ACP error; upstream origin not documented",
        ))
    }
}

fn classify_frame(
    value: Value,
    fenced: &Arc<StdMutex<HashMap<String, FencedKind>>>,
) -> PumpAction<AcpFrame> {
    if value.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return PumpAction::Malformed(
            format!(
                "{} stream contained an invalid JSON-RPC version",
                super::vendor::label()
            )
            .to_owned(),
        );
    }
    if let Some(id) = value.get("id").cloned() {
        if value.get("method").is_some() {
            let method = value
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            return PumpAction::Request(AcpFrame::ServerRequest {
                id,
                method,
                params: value.get("params").cloned().unwrap_or(Value::Null),
            });
        }
        let result = match (value.get("result").cloned(), value.get("error").cloned()) {
            (Some(result), None) => Ok(result),
            (None, Some(error)) if error["data"]["kind"] == "sessionNotFound" => Err(Error::new(
                ErrorCode::NativeRejected,
                format!(
                    "{} could not find the saved session. Start a new session.",
                    super::vendor::label()
                ),
            )),
            (None, Some(error)) => match (
                error.get("code").and_then(Value::as_i64),
                error.get("message").and_then(Value::as_str),
            ) {
                (Some(code), Some(message)) => map_response_error(code, message.to_owned()),
                _ => Err(Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "{} ACP error response did not match its envelope",
                        super::vendor::label()
                    ),
                )),
            },
            _ => {
                return PumpAction::Malformed(
                    format!(
                        "{} ACP response did not contain exactly one result or error",
                        super::vendor::label()
                    )
                    .to_owned(),
                );
            }
        };
        let key = id
            .as_str()
            .map(ToOwned::to_owned)
            .or_else(|| serde_json::to_string(&id).ok());
        let Some(key) = key else {
            return PumpAction::Skip;
        };
        let kind = fenced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        if let Some(kind) = kind {
            return PumpAction::Emit(match kind {
                FencedKind::Prompt => AcpFrame::PromptResponse(result, value.get("error").cloned()),
                FencedKind::Steer(turn, reply) => AcpFrame::SteerResponse(turn, reply, result),
                FencedKind::Load => AcpFrame::LoadResponse {
                    request_id: key,
                    result,
                },
                FencedKind::StopBarrier => AcpFrame::StopBarrierResponse {
                    request_id: key,
                    result,
                },
            });
        }
        return PumpAction::Route { key, result };
    }
    match value.get("method").and_then(Value::as_str) {
        Some("session/update") => PumpAction::Emit(AcpFrame::Update(
            value.get("params").cloned().unwrap_or(Value::Null),
        )),
        Some(method) if method.trim().is_empty() => PumpAction::Malformed(
            format!(
                "{} notification did not contain a method name",
                super::vendor::label()
            )
            .to_owned(),
        ),
        Some(method) => {
            if value.get("result").is_some() || value.get("error").is_some() {
                return PumpAction::Malformed(
                    format!(
                        "{} notification also contained a response body",
                        super::vendor::label()
                    )
                    .to_owned(),
                );
            }
            let params = value.get("params").cloned();
            if params
                .as_ref()
                .is_some_and(|params| !params.is_object() && !params.is_array())
            {
                return PumpAction::Malformed(
                    format!(
                        "{} notification params were not structured",
                        super::vendor::label()
                    )
                    .to_owned(),
                );
            }
            PumpAction::Emit(AcpFrame::UnclassifiedNotification {
                method: method.to_owned(),
                params,
            })
        }
        None => PumpAction::Malformed(
            format!(
                "{} frame was not a notification or response",
                super::vendor::label()
            )
            .to_owned(),
        ),
    }
}

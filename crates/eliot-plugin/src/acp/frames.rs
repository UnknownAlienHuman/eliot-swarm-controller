//! Prompt replies follow preceding updates through the same ordered queue.
use agent_client_protocol_schema::{JsonRpcMessage, Notification, Request, Response};
use std::{
    collections::HashMap,
    process::ExitStatus,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use crate::{
    acp::PreparedRequest,
    native_transport::{
        NativeChild, NativeFrameReceiver, NativeLaunch, NativeStreamFault, PumpAction, PumpMode,
        spawn_pumped,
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
    StopBarrier(String, super::vendor::HookStop),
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
    LoadResponse(Result<Value>),
    /// Ordered read-only barrier after an Antigravity `Stop` hook.
    StopBarrierResponse(String, super::vendor::HookStop, Result<Value>),
    /// An agent-to-client request (permission, terminal, fs, elicitation).
    ServerRequest {
        id: Value,
        method: String,
        params: Value,
    },
}

pub(crate) type Fences = Arc<StdMutex<HashMap<String, FencedKind>>>;
pub(crate) struct FencedGuard {
    fenced: Fences,
    id: String,
}

impl Drop for FencedGuard {
    fn drop(&mut self) {
        self.fenced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

pub(crate) use super::Client as AcpChannel;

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
        let redaction = policy.clone();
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
            move |value| classify_frame(value, &fenced_classify, &redaction),
            Some(AcpFrame::StreamFault),
            Some(("session/update", AcpFrame::OversizedUpdate)),
        )
        .await?;
        let client = AcpChannel {
            writer: transport.writer(),
            pending,
            stderr: transport.stderr_view(),
            policy,
            labels: super::vendor::vendor().labels,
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
    pub fn prepare_fenced(
        &self,
        method: &str,
        params: Value,
        kind: FencedKind,
    ) -> Result<(PreparedRequest, FencedGuard)> {
        let request = self.prepare_request(method, params)?;
        let id = request.id.clone();
        self.fenced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone(), kind);
        let registration = FencedGuard {
            fenced: Arc::clone(&self.fenced),
            id,
        };
        Ok((request, registration))
    }

    /// Dispatch after the event owner has taken the registration, so a
    /// slow commit cannot delay the send acknowledgement or retire its fence.
    pub async fn dispatch_fenced_write(
        &self,
        write: PreparedRequest,
        deadline: Instant,
    ) -> Result<()> {
        self.send(write.encoded, deadline)
            .await
            .map_err(|e| super::dispatch_error(&write.method, e))
    }
}

fn response_error(error: &agent_client_protocol_schema::Error, policy: &SecretPolicy) -> Error {
    use agent_client_protocol_schema::ErrorCode as Acp;
    let label = super::vendor::label();
    let mapped = match error.code {
        Acp::AuthRequired => {
            Error::new(ErrorCode::AuthRequired, format!("{label} requires sign-in"))
        }
        _ if error
            .data
            .as_ref()
            .is_some_and(|d| d["kind"] == "sessionNotFound") =>
        {
            Error::new(
                ErrorCode::NativeRejected,
                "Could not find the saved session. Start a new session.",
            )
        }
        Acp::InvalidParams | Acp::InvalidRequest | Acp::MethodNotFound => Error::new(
            ErrorCode::NativeRejected,
            policy.redact_bounded(&error.message, 2048),
        ),
        code => Error::new(
            ErrorCode::Unknown,
            format!(
                "{label} ACP error {}: {}",
                i32::from(code),
                policy.redact_bounded(&error.message, 2048)
            ),
        ),
    };
    mapped.with_where(super::vendor::site("native.response"))
}

fn classify_frame(value: Value, fenced: &Fences, policy: &SecretPolicy) -> PumpAction<AcpFrame> {
    let invalid =
        || PumpAction::Malformed(format!("{} sent invalid JSON-RPC", super::vendor::label()));
    if value.get("method").is_some() {
        if value.get("result").is_some() || value.get("error").is_some() {
            return invalid();
        }
        if value.get("id").is_some() {
            let Ok(request) = serde_json::from_value::<JsonRpcMessage<Request<Value>>>(value)
            else {
                return invalid();
            };
            let Request { id, method, params } = request.into_inner();
            return PumpAction::Request(AcpFrame::ServerRequest {
                id: serde_json::json!(id),
                method: method.to_string(),
                params: params.unwrap_or_default(),
            });
        }
        let Ok(note) = serde_json::from_value::<JsonRpcMessage<Notification<Value>>>(value) else {
            return invalid();
        };
        let Notification { method, params } = note.into_inner();
        return match method.as_ref() {
            "session/update" => PumpAction::Emit(AcpFrame::Update(params.unwrap_or_default())),
            "" => invalid(),
            _ => PumpAction::Emit(AcpFrame::UnclassifiedNotification {
                method: method.to_string(),
                params,
            }),
        };
    }
    if value.get("result").is_some() == value.get("error").is_some() {
        return invalid();
    }
    let Ok(response) = serde_json::from_value::<JsonRpcMessage<Response<Value>>>(value) else {
        return invalid();
    };
    let (id, result, raw_error) = match response.into_inner() {
        Response::Result { id, result } => (id, Ok(result), None),
        Response::Error { id, error } => {
            let result = Err(response_error(&error, policy));
            (id, result, Some(serde_json::json!(error)))
        }
    };
    let key = id.to_string();
    let kind = fenced
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&key);
    PumpAction::Emit(match kind {
        Some(FencedKind::Prompt) => AcpFrame::PromptResponse(result, raw_error),
        Some(FencedKind::Steer(turn, reply)) => AcpFrame::SteerResponse(turn, reply, result),
        Some(FencedKind::Load) => AcpFrame::LoadResponse(result),
        Some(FencedKind::StopBarrier(turn, stop)) => {
            AcpFrame::StopBarrierResponse(turn, stop, result)
        }
        None => return PumpAction::Route { key, result },
    })
}

//! Shared stdio NDJSON JSON-RPC client for native plugin hosts.
//!
//! Moved verbatim from the Codex plugin's native client (the Muse plugin carried
//! a line-for-line copy with different nouns); the two hosts differ only in the
//! [`NativeStdioConfig`] labels and in how they map a native response error to
//! an outcome. Behaviour is unchanged for both callers.
//!
//! Process ownership, the stdin writer queue, the bounded line pump, output
//! drain and termination live in [`crate::native_transport`] and are shared
//! with the stream-json layer; this module is only the JSON-RPC framing.

use eliot_core::ErrorCode;
use std::{marker::PhantomData, process::ExitStatus};

use serde::Serialize;
use serde_json::{Map, Value};
use tokio::{
    sync::{Semaphore, watch},
    time::{Instant, timeout_at},
};

use eliot_core::{Error, Result, SecretPolicy, StderrSnapshot};

use crate::StderrView;
use crate::native_transport::{
    NativeChild, NativeFrameReceiver, NativeLabels, NativeRpcError, NativeWriter,
    OutboundNotification, OutboundRequest, OutboundResponse, OutboundResult, PendingCalls,
    ProcessExit, PumpAction, PumpMode, encode_frame, spawn_pumped,
};
use std::sync::Arc;

pub use crate::native_transport::{NativeLaunch, NativeStreamFault, StreamState};

const MAX_PENDING_CALLS: usize = 16;

/// Per-host parameterization: display nouns plus the response-error mapping.
///
/// Both native hosts implement this; the transport below is shared.
pub trait NativeStdioConfig: Clone + Send + Sync + 'static {
    /// Full server noun in diagnostics, e.g. `"Codex app-server"`.
    const SERVER: &'static str;
    /// Short host noun in diagnostics, e.g. `"Codex"`.
    const SHORT: &'static str;
    /// Request id prefix, e.g. `"codex"`.
    const ID_PREFIX: &'static str;
    /// Inbound method names this host can legitimately send (notifications
    /// and server requests Eliot consumes). Oversized-frame diagnosis
    /// records a method only on exact match here; everything else is
    /// omitted, so arbitrary host tokens never enter persisted gaps.
    const OVERSIZED_KNOWN_METHODS: &'static [&'static str];
    /// Map a native JSON-RPC response error to a call outcome.
    fn map_response_error(error: NativeJsonRpcErrorBody) -> Result<Value>;

    /// Whether the host semantically consumes a native notification method.
    /// A well-formed notification with any other method is dropped at the pump
    /// (Skip) before the bounded queue, exactly as if the event task ignored it.
    /// Server requests and responses are never filtered. The default keeps every
    /// notification (previous behavior).
    fn consumes_notification(method: &str) -> bool {
        let _ = method;
        true
    }

    fn best_effort_notification(_method: &str) -> bool {
        false
    }
}

pub enum NativeFrame {
    Notification {
        method: String,
        params: Value,
    },
    BestEffortNotification {
        method: String,
        params: Value,
        gap: bool,
    },
    Request {
        id: Value,
        method: String,
        params: Value,
    },
}

/// Internal startup signal: the owned native endpoint exited after a
/// dispatched start/resume effect, so the operation remains unknown while the
/// daemon settles plugin custody and Agent loss.
pub const NATIVE_ENDPOINT_EXITED: &str = "native_endpoint_exited";

/// Minimal JSON-RPC error body decoded from native responses.
#[derive(Debug, Clone, PartialEq, Serialize, serde::Deserialize)]
pub struct NativeJsonRpcErrorBody {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

#[derive(Clone)]
pub struct StdioClient<C> {
    writer: NativeWriter,
    pending: PendingCalls,
    pending_slots: Arc<Semaphore>,
    process_exit: watch::Receiver<Option<ProcessExit>>,
    stderr: StderrView,
    policy: SecretPolicy,
    config: PhantomData<C>,
}

pub struct StdioProcess<C> {
    pub transport: NativeChild,
    client: StdioClient<C>,
    frames: Option<NativeFrameReceiver<NativeFrame>>,
    stream: watch::Receiver<StreamState>,
}

#[derive(serde::Deserialize)]
struct NativeServerRequest {
    id: Value,
    method: String,
    #[serde(default)]
    params: Option<Value>,
}

#[derive(serde::Deserialize)]
struct NativeServerResponse {
    id: Value,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<NativeJsonRpcErrorBody>,
}

#[derive(serde::Deserialize)]
struct NativeServerNotification {
    method: String,
    #[serde(default)]
    params: Option<Value>,
}

impl<C: NativeStdioConfig> StdioProcess<C> {
    pub async fn spawn(launch: NativeLaunch, policy: SecretPolicy) -> Result<Self> {
        Self::spawn_with_mode(launch, policy, PumpMode::LossyOverflow).await
    }

    /// The frame consumer must keep draining while a correlated native reply
    /// is pending. On saturation the pump retains the frame and pauses stdout.
    pub async fn spawn_backpressured(launch: NativeLaunch, policy: SecretPolicy) -> Result<Self> {
        Self::spawn_with_mode(launch, policy, PumpMode::LosslessBackpressure).await
    }

    async fn spawn_with_mode(
        launch: NativeLaunch,
        policy: SecretPolicy,
        mode: PumpMode,
    ) -> Result<Self> {
        let labels = NativeLabels {
            short: C::SHORT,
            server: C::SERVER,
        };
        let (transport, pending, frame_rx, stream_rx) = spawn_pumped(
            launch,
            policy.clone(),
            labels,
            C::ID_PREFIX,
            mode,
            C::OVERSIZED_KNOWN_METHODS,
            classify_jsonrpc_frame::<C>,
            None,
            None,
        )
        .await?;
        let client = StdioClient {
            writer: transport.writer(),
            pending,
            pending_slots: Arc::new(Semaphore::new(MAX_PENDING_CALLS)),
            process_exit: transport.process_exit_signal(),
            stderr: transport.stderr_view(),
            policy,
            config: PhantomData,
        };

        Ok(Self {
            transport,
            client,
            frames: Some(frame_rx),
            stream: stream_rx,
        })
    }

    /// The actual app-server child PID; birth and custody are verified by the host.
    pub fn pid(&self) -> Option<u32> {
        self.transport.pid()
    }

    pub fn client(&self) -> StdioClient<C> {
        self.client.clone()
    }

    pub fn take_frames(&mut self) -> Result<NativeFrameReceiver<NativeFrame>> {
        self.frames.take().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                format!("{} native event reader already has an owner", C::SHORT),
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

    /// End the owned stdio server. A graceful close drops stdin so the
    /// server sees EOF and exits on its own; flushing alone kept
    /// `codex app-server` waiting on stdin for the whole kill grace on every
    /// stop. The kill fires only when that exit cannot be confirmed.
    pub async fn terminate(&mut self, force: bool, deadline: Instant) -> Result<ExitStatus> {
        self.transport
            .terminate_dropping_input(force, deadline)
            .await
    }
}

impl<C> Drop for StdioProcess<C> {
    fn drop(&mut self) {
        // Owner drop/cancel: fence the writer+router before the transport's
        // own Drop aborts reader/waiter. In-flight calls resolve Unknown now;
        // fresh writes are refused `native_not_dispatched` by the shared
        // closed flag. No await here; fail_all only drains the pending map.
        self.client.pending.fail_all(Error::new(
            ErrorCode::Unknown,
            "native process dropped with an outcome pending",
        ));
    }
}

impl<C: NativeStdioConfig> StdioClient<C> {
    pub async fn call(&self, method: &str, params: Value, deadline: Instant) -> Result<Value> {
        self.call_inner(method, params, Some(deadline))
            .await
            .map_err(|error| self.diagnostic_error(error))
    }

    /// Wait for the correlated reply or owned process/stream exit. Used only
    /// for a tracked metadata startup reader; its owner can cancel and reap it.
    pub async fn call_wait(&self, method: &str, params: Value) -> Result<Value> {
        self.call_inner(method, params, None)
            .await
            .map_err(|error| self.diagnostic_error(error))
    }

    pub fn stderr_snapshot(&self) -> StderrSnapshot {
        self.stderr.snapshot()
    }

    pub fn diagnostic_error(&self, error: Error) -> Error {
        crate::harness_diagnostic(error, &self.policy, Some(self.stderr_snapshot()))
    }

    async fn call_inner(
        &self,
        method: &str,
        params: Value,
        deadline: Option<Instant>,
    ) -> Result<Value> {
        if method.trim().is_empty() || !params.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("{} call requires a method and object params", C::SERVER),
            ));
        }

        let id = self.pending.mint_id()?;
        // Envelope IDs are our own routing metadata (turn/command/agent),
        // extracted before the params move into the frame. Never content.
        let envelope = crate::debug::envelope_ids(&params);
        let encoded = encode_frame(
            C::SERVER,
            &OutboundRequest {
                jsonrpc: "2.0",
                id: id.clone(),
                method,
                params,
            },
        )?;
        let slot = Arc::clone(&self.pending_slots).acquire_owned();
        let _permit = if let Some(deadline) = deadline {
            timeout_at(deadline, slot).await.map_err(|_| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!(
                        "{} request capacity deadline elapsed before dispatch",
                        C::SHORT
                    ),
                )
            })?
        } else {
            slot.await
        }
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                format!("{} response router closed before dispatch", C::SHORT),
            )
        })?;

        if self.pending.is_closed() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!("{} response router closed before dispatch", C::SHORT),
            ));
        }
        let request_bytes = encoded.len();
        let (_guard, response_rx) = self.pending.insert(id, method, request_bytes);
        let write = if let Some(deadline) = deadline {
            self.write_encoded(encoded, deadline).await
        } else {
            self.write_encoded_wait(encoded).await
        };
        if let Err(error) = write {
            if error.code == ErrorCode::NativeNotDispatched {
                return Err(error);
            }
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("{} {method} dispatch outcome is unknown", C::SHORT),
            ));
        }
        // One metadata-only debug record per native request: method,
        // direction, size and envelope IDs. The correlated reply is recorded
        // at routing with both sizes and latency. Never frame content.
        {
            let mut refs: Vec<(&str, &str)> = Vec::with_capacity(2 + envelope.len());
            refs.push(("method", method));
            refs.push(("direction", "out"));
            for (key, value) in &envelope {
                refs.push((*key, value.as_str()));
            }
            crate::debug::record(
                "plugin.frame",
                &refs,
                &[("request_bytes", request_bytes.min(u64::MAX as usize) as u64)],
            );
        }
        let response = if let Some(deadline) = deadline {
            timeout_at(deadline, response_rx).await.map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    format!("{} {method} response is unknown", C::SHORT),
                )
            })?
        } else {
            let mut process_exit = self.process_exit.clone();
            let mut response_rx = response_rx;
            tokio::select! {
                biased;
                response = &mut response_rx => response,
                _ = async {
                    loop {
                        if process_exit.borrow().is_some()
                            || process_exit.changed().await.is_err()
                        {
                            break;
                        }
                    }
                } => return Err(Error::new(
                    ErrorCode::Unknown,
                    format!("{} process exited before {method} replied", C::SERVER),
                )),
            }
        };
        response.map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                format!("{} {method} response channel closed", C::SHORT),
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
                format!("{} notification has invalid method or params", C::SERVER),
            ));
        }
        let envelope = params
            .as_ref()
            .map(crate::debug::envelope_ids)
            .unwrap_or_default();
        let encoded = encode_frame(
            C::SERVER,
            &OutboundNotification {
                jsonrpc: "2.0",
                method,
                params,
            },
        )?;
        {
            let request_bytes = encoded.len();
            let mut refs: Vec<(&str, &str)> = Vec::with_capacity(2 + envelope.len());
            refs.push(("method", method));
            refs.push(("direction", "out"));
            for (key, value) in &envelope {
                refs.push((*key, value.as_str()));
            }
            crate::debug::record(
                "plugin.frame",
                &refs,
                &[("request_bytes", request_bytes.min(u64::MAX as usize) as u64)],
            );
        }
        self.write_encoded(encoded, deadline).await
    }

    pub async fn notify_wait(&self, method: &str, params: Option<Value>) -> Result<()> {
        if method.trim().is_empty() || params.as_ref().is_some_and(|value| !value.is_object()) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("{} notification has invalid method or params", C::SERVER),
            ));
        }
        let encoded = encode_frame(
            C::SERVER,
            &OutboundNotification {
                jsonrpc: "2.0",
                method,
                params,
            },
        )?;
        self.write_encoded_wait(encoded).await
    }

    pub async fn close_input(&self, deadline: Instant) -> Result<()> {
        self.writer.close_input(deadline).await
    }

    pub async fn reply_server_request(
        &self,
        id: Value,
        result: Value,
        deadline: Instant,
    ) -> Result<()> {
        let encoded = encode_frame(
            C::SERVER,
            &OutboundResult {
                jsonrpc: "2.0",
                id,
                result,
            },
        )?;
        self.write_encoded(encoded, deadline).await
    }

    pub async fn reject_unsupported_request(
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
            C::SERVER,
            &OutboundResponse {
                jsonrpc: "2.0",
                id,
                error: NativeRpcError { code, message },
            },
        )?;
        self.write_encoded(encoded, deadline).await
    }

    async fn write_encoded(&self, encoded: String, deadline: Instant) -> Result<()> {
        self.writer
            .send(encoded, deadline)
            .await
            .map_err(|error| self.diagnostic_error(error))
    }

    async fn write_encoded_wait(&self, encoded: String) -> Result<()> {
        self.writer
            .send_wait(encoded)
            .await
            .map_err(|error| self.diagnostic_error(error))
    }
}

fn classify_jsonrpc_frame<C: NativeStdioConfig>(value: Value) -> PumpAction<NativeFrame> {
    if !valid_jsonrpc_version(&value) {
        return PumpAction::Malformed(format!(
            "{} stream contained an invalid JSON-RPC version",
            C::SERVER
        ));
    }

    if let Some(id) = value.get("id").cloned() {
        if value.get("method").is_some() {
            let request: NativeServerRequest = match serde_json::from_value(value) {
                Ok(request) => request,
                Err(_) => {
                    return PumpAction::Malformed(format!(
                        "{} server request did not match its JSON-RPC envelope",
                        C::SHORT
                    ));
                }
            };
            if request.id != id {
                return PumpAction::Malformed(format!(
                    "{} server request id changed while decoding",
                    C::SHORT
                ));
            }
            PumpAction::Request(NativeFrame::Request {
                id: request.id,
                method: request.method,
                params: request.params.unwrap_or_else(empty_object),
            })
        } else if value.get("result").is_some() || value.get("error").is_some() {
            let response: NativeServerResponse = match serde_json::from_value(value) {
                Ok(response) => response,
                Err(_) => {
                    return PumpAction::Malformed(format!(
                        "{} server response did not match its JSON-RPC envelope",
                        C::SHORT
                    ));
                }
            };
            if response.id != id {
                return PumpAction::Malformed(format!(
                    "{} server response id changed while decoding",
                    C::SHORT
                ));
            }
            let result = match (response.result, response.error) {
                (Some(result), None) => Ok(result),
                (None, Some(error)) => C::map_response_error(error),
                _ => Err(Error::new(
                    ErrorCode::NativeProtocol,
                    format!(
                        "{} response must contain exactly one result or error",
                        C::SHORT
                    ),
                )),
            };
            let key = response
                .id
                .as_str()
                .map(ToOwned::to_owned)
                .or_else(|| serde_json::to_string(&response.id).ok());
            let Some(key) = key else {
                return PumpAction::Skip;
            };
            PumpAction::Route { key, result }
        } else {
            PumpAction::Malformed(format!(
                "{} response omitted both result and error",
                C::SERVER
            ))
        }
    } else {
        if value.get("method").is_none() {
            return PumpAction::Malformed(format!(
                "{} frame was not a notification or response",
                C::SERVER
            ));
        }
        let notification: NativeServerNotification = match serde_json::from_value(value) {
            Ok(notification) => notification,
            Err(_) => {
                return PumpAction::Malformed(format!(
                    "{} notification did not match its JSON-RPC envelope",
                    C::SHORT
                ));
            }
        };
        if !C::consumes_notification(&notification.method) {
            return PumpAction::Skip;
        }
        if C::best_effort_notification(&notification.method) {
            return PumpAction::BestEffort(Box::new(move |gap| {
                NativeFrame::BestEffortNotification {
                    method: notification.method,
                    params: notification.params.unwrap_or_else(empty_object),
                    gap,
                }
            }));
        }
        PumpAction::Emit(NativeFrame::Notification {
            method: notification.method,
            params: notification.params.unwrap_or_else(empty_object),
        })
    }
}

fn valid_jsonrpc_version(value: &Value) -> bool {
    value
        .get("jsonrpc")
        .is_none_or(|version| version.as_str() == Some("2.0"))
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

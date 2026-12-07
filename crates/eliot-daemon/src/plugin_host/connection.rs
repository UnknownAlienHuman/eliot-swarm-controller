use eliot_core::ErrorCode;
use eliot_core::{Error, FailureOrigin, Result, SecretPolicy};
use eliot_plugin::protocol::{
    DecodeErrorKind, EncodeErrorKind, PrivateIncoming as Incoming, decode_private_frame,
    encode_private_frame, valid_private_id,
};
use eliot_plugin::sync::LockExt;
use eliot_plugin::{MAX_FRAME_BYTES, RpcError, RpcRequest, RpcResponse};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{Mutex, mpsc, oneshot, watch},
    time::{Instant, timeout_at},
};
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec};

const PIPE_QUEUE_CAPACITY: usize = 16;
const METADATA_DISPATCH_GRACE: Duration = Duration::from_secs(2);
pub(crate) const MAX_PENDING_CALLS: usize = 32;
pub(super) const PLUGIN_TRANSPORT_WHERE: &str = "plugin.command.transport";

type Pending = HashMap<String, oneshot::Sender<Result<RpcResponse>>>;

#[derive(Clone)]
pub(crate) struct PluginClient {
    inner: Arc<ClientInner>,
}

struct ClientInner {
    writer: mpsc::Sender<WriterMessage>,
    pending: Mutex<Pending>,
    next_id: AtomicU64,
    closed: Mutex<Option<Error>>,
    closed_signal: watch::Sender<()>,
    reader_closed: AtomicBool,
    reader_drained: AtomicBool,
    /// Decoded `events.put` frames that carry an exact turn's native
    /// `turn.completed`. Each entry lives as long as its request's mark (see
    /// `TerminalWrite`).
    terminal_writes: std::sync::Mutex<Vec<Weak<TerminalWrite>>>,
}

/// One `events.put` frame carrying `turn.completed` for exact turns. The mark
/// travels with the request from decode until intake asks for the next
/// request, so it covers queueing, the Store wait and the commit. Dropping it
/// (finished, refused, or never consumed because the connection closed)
/// clears it. Recovery defers while it is set only to avoid a needless
/// `unknown`: a terminal that commits after a recovery settlement resolves it.
struct TerminalWrite {
    agent_id: String,
    generation: i64,
    turn_ids: Vec<String>,
}

struct Outbound {
    frame: String,
    deadline: Instant,
    written: oneshot::Sender<Result<()>>,
}

enum WriterMessage {
    Frame(Outbound),
    Close {
        deadline: Instant,
        closed: oneshot::Sender<Result<()>>,
    },
}

pub(crate) struct PluginConnection {
    client: PluginClient,
    requests: mpsc::Receiver<(RpcRequest, Option<Arc<TerminalWrite>>)>,
    /// The terminal-write mark of the request intake is serving.
    serving: Option<Arc<TerminalWrite>>,
}

/// A request whose frame has been written and whose correlated response is
/// still owned by the caller.
pub(crate) struct PendingCall {
    inner: Arc<ClientInner>,
    key: String,
    method: String,
    response: oneshot::Receiver<Result<RpcResponse>>,
    registered: bool,
}

impl PluginConnection {
    pub(crate) fn new<R, W>(reader: R, writer: W) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (writer_tx, writer_rx) = mpsc::channel(PIPE_QUEUE_CAPACITY);
        let (request_tx, request_rx) = mpsc::channel(PIPE_QUEUE_CAPACITY);
        let (closed_signal, _) = watch::channel(());
        let inner = Arc::new(ClientInner {
            writer: writer_tx,
            pending: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
            closed: Mutex::new(None),
            closed_signal,
            reader_closed: AtomicBool::new(false),
            reader_drained: AtomicBool::new(false),
            terminal_writes: std::sync::Mutex::new(Vec::new()),
        });
        let client = PluginClient {
            inner: Arc::clone(&inner),
        };

        tokio::spawn(writer_loop(writer, writer_rx, Arc::clone(&inner)));
        tokio::spawn(reader_loop(reader, request_tx, client.clone()));

        Self {
            client,
            requests: request_rx,
            serving: None,
        }
    }

    pub(crate) fn client(&self) -> PluginClient {
        self.client.clone()
    }

    /// Intake asks for the next request only after it finished the previous
    /// one, so the previous request's terminal write has committed or failed.
    pub(crate) async fn next_request(&mut self) -> Option<RpcRequest> {
        self.serving = None;
        let (request, mark) = self.requests.recv().await?;
        self.serving = mark;
        Some(request)
    }
}

impl PluginClient {
    /// Observe transport closure, never native completion or a call timeout.
    pub(crate) async fn wait_closed(&self) {
        let mut closed = self.inner.closed_signal.subscribe();
        if self.inner.closed.lock().await.is_some() {
            return;
        }
        let _ = closed.changed().await;
    }

    /// Transport EOF/framing failure, never a native session/command outcome.
    pub(crate) fn reader_closed(&self) -> bool {
        self.inner.reader_closed.load(Ordering::Acquire)
    }

    pub(super) fn reader_drained(&self) -> bool {
        self.inner.reader_drained.load(Ordering::Acquire)
    }

    /// Whether the plugin's own terminal write for this exact turn reached
    /// the host and intake has not finished it yet.
    pub(crate) fn terminal_write_in_flight(
        &self,
        agent_id: &str,
        generation: i64,
        turn_id: &str,
    ) -> bool {
        self.inner
            .terminal_writes
            .lock_recover()
            .iter()
            .filter_map(Weak::upgrade)
            .any(|write| {
                write.agent_id == agent_id
                    && write.generation == generation
                    && write.turn_ids.iter().any(|id| id == turn_id)
            })
    }

    /// Mark a decoded `events.put` frame that carries exact-turn terminals.
    /// Live marks are bounded by the request queue plus the one being served.
    fn mark_terminal_write(&self, params: &Value) -> Option<Arc<TerminalWrite>> {
        let turn_ids: Vec<String> = params["events"]
            .as_array()?
            .iter()
            .filter(|event| event["kind"] == "turn.completed")
            .filter_map(|event| event["data"]["turn_id"].as_str().map(str::to_owned))
            .collect();
        if turn_ids.is_empty() {
            return None;
        }
        let mark = Arc::new(TerminalWrite {
            agent_id: params["agent_id"].as_str()?.to_owned(),
            generation: params["generation"].as_i64()?,
            turn_ids,
        });
        let mut writes = self.inner.terminal_writes.lock_recover();
        writes.retain(|write| write.strong_count() > 0);
        writes.push(Arc::downgrade(&mark));
        Some(mark)
    }

    /// Enqueue one host request and return only after the writer confirms the
    /// complete frame was sent. Its response stays in the shared reader's
    /// bounded pending map until `PendingCall::finish` or drop.
    pub(crate) async fn begin_call(
        &self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<PendingCall> {
        if method.trim().is_empty() || !params.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "plugin RPC requires a method and object params",
            ));
        }
        if let Some(error) = self.inner.closed.lock().await.clone() {
            return Err(error);
        }

        let sequence = self
            .inner
            .next_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| {
                Error::new(ErrorCode::Internal, "plugin RPC id space exhausted")
                    .with_where("plugin.command.queue")
                    .with_origin(FailureOrigin::Swarm, "plugin RPC id space exhausted")
            })?;
        let id = Value::String(format!("host-{sequence}"));
        let key = id_key(&id)?;
        let request = RpcRequest {
            jsonrpc: "2.0".to_owned(),
            id: id.clone(),
            method: method.to_owned(),
            params,
        };
        // Only this local encoding boundary proves no frame was enqueued.
        // Errors from the awaited transport or plugin reply retain C1 uncertainty.
        let frame = encode_frame(&request).map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "plugin request could not be encoded within its frame bound before dispatch",
            )
        })?;

        let (response_tx, response_rx) = oneshot::channel();
        {
            let mut pending = self.inner.pending.lock().await;
            if pending.len() >= MAX_PENDING_CALLS {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "plugin has reached its bounded in-flight request limit",
                ));
            }
            pending.insert(key.clone(), response_tx);
        }

        let mut call = PendingCall {
            inner: Arc::clone(&self.inner),
            key,
            method: method.to_owned(),
            response: response_rx,
            registered: true,
        };
        if let Err(error) = self.send_frame(frame, deadline).await {
            call.remove_pending().await;
            return Err(error);
        }

        Ok(call)
    }

    /// Send one host request and await its matching plugin response while the
    /// independent reader continues routing plugin requests and other responses.
    pub(crate) async fn call(
        &self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Value> {
        // Debug mode times every daemon-to-plugin call at this choke
        // point: method, elapsed milliseconds, ok/error. The method
        // vocabulary is ours; params and results never enter the record.
        let debug_started = crate::logging::is_debug().then(std::time::Instant::now);
        let result = self
            .begin_call(method, params, deadline)
            .await?
            .finish(deadline)
            .await;
        if let Some(started) = debug_started {
            let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            let fields = [
                ("elapsed_ms", elapsed_ms),
                ("ok", u64::from(result.is_ok())),
            ];
            match &result {
                Ok(_) => crate::logging::record_debug(
                    &SecretPolicy::default(),
                    "plugin.call.ok",
                    &[("method", method)],
                    &fields,
                ),
                Err(error) => crate::logging::record_debug(
                    &SecretPolicy::default(),
                    "plugin.call.error",
                    &[
                        ("producer", "daemon.plugin_host"),
                        ("method", method),
                        ("error_code", error.code.as_str()),
                    ],
                    &fields,
                ),
            }
        }
        result
    }

    /// A metadata startup call may be slow while its owned native process is
    /// initializing. Bound dispatch, then wait for a reply or connection loss;
    /// the owning reader's cancellation closes the process and drops this call.
    pub(crate) async fn call_wait(&self, method: &str, params: Value) -> Result<Value> {
        self.begin_call(method, params, Instant::now() + METADATA_DISPATCH_GRACE)
            .await?
            .finish_wait()
            .await
    }

    pub(crate) async fn respond(
        &self,
        id: Value,
        result: std::result::Result<Value, Error>,
        deadline: Instant,
    ) -> Result<()> {
        let response = match result {
            Ok(result) => RpcResponse::success(id, result),
            Err(error) => {
                let mut data = json!({"code": error.code});
                if let Ok(value) = serde_json::to_value(&error) {
                    // Daemon error replies keep the typed failure location
                    // and origin the daemon classified, so the plugin side
                    // can report why and where without guessing from text.
                    for key in [
                        "where",
                        "origin",
                        "origin_evidence",
                        "exit_code",
                        "ntstatus",
                        "diagnostics",
                    ] {
                        if let Some(field) = value.get(key) {
                            data[key] = field.clone();
                        }
                    }
                }
                RpcResponse::failure(
                    id,
                    RpcError {
                        code: -32000,
                        message: *error.message,
                        data: Some(data),
                    },
                )
            }
        };
        self.send_frame(encode_frame(&response)?, deadline).await
    }

    /// Flush queued protocol frames, then close only the plugin's stdin write
    /// half. The independent stdout reader remains alive to drain EOF.
    pub(crate) async fn close_input(&self, deadline: Instant) -> Result<()> {
        let (closed_tx, closed_rx) = oneshot::channel();
        let message = WriterMessage::Close {
            deadline,
            closed: closed_tx,
        };
        match timeout_at(deadline, self.inner.writer.send(message)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "plugin input writer is already closed",
                ));
            }
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "plugin input close was not queued before its deadline",
                ));
            }
        }
        match timeout_at(deadline, closed_rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(Error::new(
                ErrorCode::Unknown,
                "plugin input writer exited before close completed",
            )),
            Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                "plugin input close exceeded its deadline",
            )),
        }
    }

    async fn send_frame(&self, frame: String, deadline: Instant) -> Result<()> {
        let (written_tx, written_rx) = oneshot::channel();
        let outbound = WriterMessage::Frame(Outbound {
            frame,
            deadline,
            written: written_tx,
        });

        match timeout_at(deadline, self.inner.writer.send(outbound)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "plugin connection closed before the frame was written",
                ));
            }
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "plugin protocol writer did not accept the frame before its deadline",
                ));
            }
        }

        let result = match timeout_at(deadline, written_rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(Error::new(
                ErrorCode::Unknown,
                "plugin protocol writer stopped during a frame",
            )),
            Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                "plugin protocol frame write exceeded its deadline",
            )),
        };
        // Once queued, the writer may have sent any prefix or the whole frame.
        // A framing/connection failure cannot prove that native I/O did not occur.
        result.map_err(unknown_transport_error)
    }
}

impl PendingCall {
    /// Wait for the exact correlated response until its absolute deadline.
    /// Reader loss still resolves it through the existing pending map.
    pub(crate) async fn finish(mut self, response_deadline: Instant) -> Result<Value> {
        let response = match timeout_at(response_deadline, &mut self.response).await {
            Ok(response) => response,
            Err(_) => {
                self.remove_pending().await;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!("plugin method {} timed out after dispatch", self.method),
                )
                .with_where(format!("plugin.command.{}", self.method))
                .with_origin(
                    FailureOrigin::Swarm,
                    "daemon plugin-call deadline elapsed while a native outcome was pending",
                ));
            }
        };
        self.resolve_response(response).await
    }

    /// The pending map is failed by connection EOF, so this does not require a
    /// wall-clock response deadline for an owned metadata reader.
    pub(crate) async fn finish_wait(mut self) -> Result<Value> {
        let response = (&mut self.response).await;
        self.resolve_response(response).await
    }

    async fn resolve_response(
        &mut self,
        response: std::result::Result<Result<RpcResponse>, oneshot::error::RecvError>,
    ) -> Result<Value> {
        self.remove_pending().await;

        let response = match response {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => return Err(unknown_transport_error(error)),
            Err(_) => {
                // The plugin died or the transport closed mid-call. The
                // panic-marker attach in settlement upgrades this when the
                // plugin left a crash marker; otherwise the origin stays
                // unknown with the missing evidence named.
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "plugin connection ended while a native outcome was pending",
                )
                .with_where("plugin.command.connection")
                .with_origin(
                    FailureOrigin::Unknown,
                    "connection loss without a plugin crash marker or error reply",
                ));
            }
        };

        response.into_result().map_err(error_from_reply)
    }

    async fn remove_pending(&mut self) {
        if self.registered {
            self.inner.pending.lock().await.remove(&self.key);
            self.registered = false;
        }
    }
}

impl Drop for PendingCall {
    fn drop(&mut self) {
        if !self.registered {
            return;
        }

        let inner = Arc::clone(&self.inner);
        let key = self.key.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                inner.pending.lock().await.remove(&key);
            });
        } else if let Ok(mut pending) = self.inner.pending.try_lock() {
            pending.remove(&self.key);
        }
    }
}

async fn writer_loop<W>(
    writer: W,
    mut outgoing: mpsc::Receiver<WriterMessage>,
    inner: Arc<ClientInner>,
) where
    W: AsyncWrite + Unpin,
{
    let mut writer = FramedWrite::new(
        writer,
        LinesCodec::new_with_max_length(MAX_FRAME_BYTES.saturating_sub(1)),
    );
    let mut closed_signal = inner.closed_signal.subscribe();
    if inner.closed.lock().await.is_some() {
        return;
    }
    loop {
        let message = tokio::select! {
            _ = closed_signal.changed() => return,
            message = outgoing.recv() => match message {
                Some(message) => message,
                None => break,
            },
        };
        let outbound = match message {
            WriterMessage::Frame(outbound) => outbound,
            WriterMessage::Close { deadline, closed } => {
                let result = match timeout_at(deadline, SinkExt::<String>::close(&mut writer)).await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(_)) => Err(Error::new(ErrorCode::Unknown, "plugin stdin close failed")),
                    Err(_) => Err(Error::new(
                        ErrorCode::Unknown,
                        "plugin stdin close timed out",
                    )),
                };
                let close_error = result.as_ref().err().cloned().unwrap_or_else(|| {
                    Error::new(ErrorCode::Unavailable, "plugin stdin was closed")
                });
                let _ = closed.send(result);
                fail_connection(&inner, close_error).await;
                return;
            }
        };
        let result = match timeout_at(outbound.deadline, writer.send(outbound.frame)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err(Error::new(
                ErrorCode::Unknown,
                "plugin protocol write failed; the native outcome may be unknown",
            )),
            Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                "plugin protocol write timed out; the native outcome may be unknown",
            )),
        };
        let failed = result.is_err();
        let failure = result.as_ref().err().cloned();
        let _ = outbound.written.send(result);
        if failed {
            fail_connection(
                &inner,
                failure.unwrap_or_else(|| Error::new(ErrorCode::Unknown, "plugin writer stopped")),
            )
            .await;
            return;
        }
    }
    fail_connection(
        &inner,
        Error::new(ErrorCode::Unknown, "plugin protocol writer was closed"),
    )
    .await;
}

async fn reader_loop<R>(
    reader: R,
    requests: mpsc::Sender<(RpcRequest, Option<Arc<TerminalWrite>>)>,
    client: PluginClient,
) where
    R: AsyncRead + Unpin,
{
    let mut reader = FramedRead::new(
        reader,
        LinesCodec::new_with_max_length(MAX_FRAME_BYTES.saturating_sub(1)),
    );
    let failure = loop {
        match reader.next().await {
            Some(Ok(line)) if line.len().saturating_add(1) <= MAX_FRAME_BYTES => {
                match decode_frame(&line) {
                    Ok(Incoming::Response(response)) => {
                        route_response(response, &client.inner).await
                    }
                    Ok(Incoming::Request(request)) => {
                        let id = request.id.clone();
                        let is_event_commit = request.method == "events.put";
                        // Marked at decode, before queueing: a refused frame
                        // drops its mark with the returned request.
                        let mark = if is_event_commit {
                            client.mark_terminal_write(&request.params)
                        } else {
                            None
                        };
                        let response_error = match requests.try_send((request, mark)) {
                            Ok(()) => None,
                            Err(mpsc::error::TrySendError::Full(_)) => Some(
                                Error::new(ErrorCode::Busy, "plugin request queue is full")
                                    .with_where("plugin.command.queue")
                                    .with_origin(
                                        FailureOrigin::Swarm,
                                        "plugin request queue is full",
                                    ),
                            ),
                            Err(mpsc::error::TrySendError::Closed(_)) => Some(if is_event_commit {
                                Error::new(ErrorCode::Rejected, "plugin request queue is closed")
                            } else {
                                Error::new(ErrorCode::Unavailable, "plugin request queue is closed")
                            }),
                        };
                        if let Some(error) = response_error {
                            let _ = client
                                .respond(
                                    id,
                                    Err(error.clone()),
                                    Instant::now() + Duration::from_secs(5),
                                )
                                .await;
                            if is_event_commit {
                                // The refused frame never reached intake. Losing its native
                                // coverage still requires daemon-owned reader settlement.
                                break error;
                            }
                        }
                    }
                    Err(error) => {
                        break Error::new(
                            ErrorCode::Unavailable,
                            format!("plugin sent an invalid protocol frame: {}", error.message),
                        );
                    }
                }
            }
            Some(Ok(_)) => {
                break Error::new(ErrorCode::FrameTooLarge, "plugin frame exceeds 1 MiB");
            }
            Some(Err(_)) => {
                break Error::new(
                    ErrorCode::Unavailable,
                    "plugin sent an invalid or oversized frame",
                );
            }
            None => {
                client.inner.reader_drained.store(true, Ordering::Release);
                break Error::new(
                    ErrorCode::Unknown,
                    "plugin output closed while a native outcome may be pending",
                );
            }
        }
    };
    client.inner.reader_closed.store(true, Ordering::Release);
    fail_connection(&client.inner, failure).await;
}

async fn route_response(response: RpcResponse, inner: &ClientInner) {
    let Ok(key) = id_key(&response.id) else {
        return;
    };
    if let Some(sender) = inner.pending.lock().await.remove(&key) {
        let _ = sender.send(Ok(response));
    }
}

async fn fail_pending(inner: &ClientInner, error: Error) {
    let error = unknown_transport_error(error);
    let pending = std::mem::take(&mut *inner.pending.lock().await);
    for (_, sender) in pending {
        let _ = sender.send(Err(error.clone()));
    }
}

fn error_from_reply(error: RpcError) -> Error {
    let (code, message) = match error.data.as_ref().and_then(|data| data.get("code")) {
        Some(value) => match value.as_str().and_then(ErrorCode::decode_wire) {
            Some(code) => (code, error.message),
            None => {
                return Error::new(ErrorCode::InvalidResponse, "invalid plugin RPC error code")
                    .with_received_rpc_code(error.code);
            }
        },
        None => (
            ErrorCode::Unknown,
            "plugin outcome unknown: plugin_error_reply_missing_code".to_owned(),
        ),
    };
    let mut value = json!({"code": code, "message": message});
    if let Some(data) = error.data.as_ref() {
        // The plugin reply carries the typed failure location and origin it
        // classified; core drops/bounds malformed optional fields
        // independently of the primary error. No tail may change C1
        // classification or imply success.
        for key in [
            "where",
            "origin",
            "origin_evidence",
            "exit_code",
            "ntstatus",
            "diagnostics",
        ] {
            if let Some(field) = data.get(key) {
                value[key] = field.clone();
            }
        }
    }
    serde_json::from_value::<Error>(value)
        .unwrap_or_else(|_| Error::new(code, message))
        .with_received_rpc_code(error.code)
}

fn unknown_transport_error(error: Error) -> Error {
    if error.code == ErrorCode::Unknown
        && error
            .message
            .strip_prefix("plugin outcome unknown: ")
            .is_some_and(|cause| {
                cause.starts_with("plugin_transport_")
                    && cause.len() <= 64
                    && cause
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            })
    {
        return error;
    }
    // Only a bounded cause code crosses this boundary. Never copy a raw frame,
    // I/O diagnostic, or plugin error body into a persisted unknown cause.
    let cause: String = error
        .code
        .as_str()
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || *character == '_')
        .take(40)
        .collect();
    let cause = if cause.is_empty() { "error" } else { &cause };
    let message = format!("plugin outcome unknown: plugin_transport_{cause}");
    let mut error = error;
    error.code = ErrorCode::Unknown;
    error.message = message.into();
    // A framing/connection failure is ours to name: the daemon-plugin
    // transport, not the plugin's last known location.
    error.failure_where = Some(PLUGIN_TRANSPORT_WHERE.into());
    error.origin = Some(FailureOrigin::Swarm);
    error.origin_evidence = Some("daemon-plugin transport failure".into());
    error
}

async fn fail_connection(inner: &ClientInner, error: Error) {
    // Transport failures are ours to name: the daemon-plugin transport, not
    // the plugin's last known location. Explicit classification survives;
    // only missing location/origin falls back here.
    let mut error = error;
    if error.failure_where.is_none() {
        error = error.with_where(PLUGIN_TRANSPORT_WHERE);
    }
    if error.origin.is_none() {
        error = error.with_origin(FailureOrigin::Swarm, "daemon-plugin transport failure");
    }
    let first = {
        let mut closed = inner.closed.lock().await;
        if closed.is_some() {
            false
        } else {
            *closed = Some(error.clone());
            true
        }
    };
    if first {
        inner.closed_signal.send_replace(());
        fail_pending(inner, error).await;
    }
}

fn decode_frame(line: &str) -> Result<Incoming> {
    decode_private_frame(line).map_err(|kind| {
        let message = match kind {
            DecodeErrorKind::InvalidJson => "plugin sent invalid JSON",
            DecodeErrorKind::NotObject => "plugin JSON-RPC frame must be an object",
            DecodeErrorKind::InvalidVersion => "plugin JSON-RPC version must be 2.0",
            DecodeErrorKind::InvalidRequest => "plugin request is malformed",
            DecodeErrorKind::InvalidRequestParams => {
                "plugin request requires an id and object params"
            }
            DecodeErrorKind::InvalidResponse => "plugin response is malformed",
        };
        Error::new(ErrorCode::Invalid, message)
    })
}

fn encode_frame<T: Serialize>(message: &T) -> Result<String> {
    encode_private_frame(message).map_err(|kind| match kind {
        EncodeErrorKind::Unencodable => Error::new(
            ErrorCode::Internal,
            "plugin JSON-RPC frame could not be encoded",
        ),
        EncodeErrorKind::TooLarge => Error::new(
            ErrorCode::FrameTooLarge,
            "plugin JSON-RPC frame exceeds 1 MiB",
        ),
    })
}

fn id_key(id: &Value) -> Result<String> {
    if !valid_private_id(id) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "JSON-RPC id must be a scalar",
        ));
    }
    serde_json::to_string(id)
        .map_err(|_| Error::new(ErrorCode::Invalid, "JSON-RPC id could not be encoded"))
}

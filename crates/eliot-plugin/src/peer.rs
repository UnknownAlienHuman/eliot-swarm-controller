use crate::protocol::{
    DecodeErrorKind, EncodeErrorKind, MAX_EVENT_BYTES, MAX_FRAME_BYTES,
    PrivateIncoming as Incoming, RpcError, RpcRequest, RpcResponse, SessionUsageSampleAck,
    SessionUsageSampleRequest, decode_private_frame, encode_private_frame,
};
use crate::sync::LockExt;
use eliot_core::ErrorCode;
use eliot_core::{
    BatchAck, Error, MAX_STDERR_DIAGNOSTIC_BYTES, Result, SourceBatch, bound_stderr_diagnostics,
    limits::bound_terminal_text,
};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{Value, json};
use std::future::Future;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, Stdin, stdin, stdout},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    time::{Instant, timeout_at},
};
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec};

pub mod journal;

const WRITE_QUEUE_CAPACITY: usize = 16;
const MAX_PENDING_CALLS: usize = 16;
const INVALID_FRAME_RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);

/// Outcome of a low-priority snapshot that yields to the next host request.
pub enum SnapshotDispatch<T> {
    Ready(T),
    Preempted(Option<RpcRequest>),
}

/// Poll one snapshot concurrently with the host request queue. A control
/// arriving first cancels the readback future so the adapter can serve it.
pub async fn preemptible_snapshot<F>(
    requests: &mut mpsc::Receiver<RpcRequest>,
    snapshot: F,
) -> SnapshotDispatch<F::Output>
where
    F: Future,
{
    tokio::select! {
        biased;
        request = requests.recv() => SnapshotDispatch::Preempted(request),
        result = snapshot => SnapshotDispatch::Ready(result),
    }
}

type PendingCalls = Arc<StdMutex<HashMap<String, oneshot::Sender<Result<Value>>>>>;

struct OutboundFrame {
    encoded: String,
    written: oneshot::Sender<Result<()>>,
}

/// Eliot's plugin-side JSON-RPC 2.0 NDJSON peer over stdin/stdout or arbitrary I/O.
///
/// The peer owns the only stream reader. Callers keep polling `next_request` while
/// outbound calls are pending so responses are routed without a second reader.
pub struct Peer<R = Stdin> {
    reader: FramedRead<R, LinesCodec>,
    client: PeerClient,
    _writer_task: tokio::task::JoinHandle<()>,
}

/// Cloneable handle for plugin-originated requests and host responses.
#[derive(Clone)]
pub struct PeerClient {
    writes: mpsc::Sender<OutboundFrame>,
    pending: PendingCalls,
    pending_slots: Arc<Semaphore>,
    next_id: Arc<AtomicU64>,
    retired: watch::Sender<bool>,
}

struct PreparedCall {
    id: String,
    encoded: String,
}

struct PendingGuard {
    pending: PendingCalls,
    id: String,
}

/// Sends event batches to the host and validates the returned acknowledgement.
pub struct CommitSink {
    client: PeerClient,
    credential: String,
}

impl<R> Peer<R>
where
    R: AsyncRead + Unpin,
{
    /// Connect the Eliot plugin peer to arbitrary reader and writer streams.
    pub fn from_io<W>(reader: R, writer: W) -> Self
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (writes, write_rx) = mpsc::channel(WRITE_QUEUE_CAPACITY);
        let pending = Arc::new(StdMutex::new(HashMap::new()));
        let writer = FramedWrite::new(writer, LinesCodec::new());
        let writer_task = tokio::spawn(writer_loop(writer, write_rx, Arc::clone(&pending)));

        let client = PeerClient {
            writes,
            pending,
            pending_slots: Arc::new(Semaphore::new(MAX_PENDING_CALLS)),
            next_id: Arc::new(AtomicU64::new(0)),
            retired: watch::Sender::new(false),
        };
        let reader = FramedRead::new(
            reader,
            LinesCodec::new_with_max_length(MAX_FRAME_BYTES.saturating_sub(1)),
        );

        Self {
            reader,
            client,
            _writer_task: writer_task,
        }
    }

    /// Clone the handle used to send plugin requests and host responses.
    pub fn client(&self) -> PeerClient {
        self.client.clone()
    }

    /// Forward host requests to an attachment owner while retaining the exact
    /// client for the connection that received each request.
    pub async fn forward_requests(
        mut self,
        requests: mpsc::Sender<(RpcRequest, PeerClient)>,
    ) {
        while let Some(request) = self.next_request().await {
            if requests.send((request, self.client.clone())).await.is_err() {
                self.client.retire();
                return;
            }
        }
        self.client.retire();
    }

    /// Read until one host request arrives, routing response frames to pending calls.
    pub async fn next_request(&mut self) -> Option<RpcRequest> {
        let mut retired = self.client.retired.subscribe();
        loop {
            let frame = tokio::select! {
                biased;
                _ = retired.wait_for(|retired| *retired) => return None,
                frame = self.reader.next() => frame,
            };
            match frame {
                Some(Ok(line)) if line.len().saturating_add(1) <= MAX_FRAME_BYTES => {
                    match decode_frame(&line) {
                        Ok(Incoming::Request(request)) => return Some(request),
                        Ok(Incoming::Response(response)) => {
                            if !self.client.route_response(response) {
                                return None;
                            }
                        }
                        Err(error) => {
                            let deadline = Instant::now() + INVALID_FRAME_RESPONSE_TIMEOUT;
                            if self
                                .client
                                .respond(Value::Null, Err(error), deadline)
                                .await
                                .is_err()
                            {
                                self.client.fail_pending(Error::new(
                                    ErrorCode::TransportWrite,
                                    "plugin protocol write failed",
                                ));
                                return None;
                            }
                        }
                    }
                }
                Some(Ok(_)) | Some(Err(_)) => {
                    self.client.fail_pending(Error::new(
                        ErrorCode::InvalidFrame,
                        "invalid or oversized NDJSON frame",
                    ));
                    return None;
                }
                None => {
                    self.client.fail_pending(Error::new(
                        ErrorCode::TransportClosed,
                        "plugin input closed",
                    ));
                    return None;
                }
            }
        }
    }
}

impl Peer<Stdin> {
    /// Connect the Eliot plugin peer to the process's stdin and stdout.
    pub fn stdio() -> Self {
        Self::from_io(stdin(), stdout())
    }
}

impl PeerClient {
    /// Send a plugin-originated request and await its matching host response.
    pub async fn call(&self, method: &str, params: Value, deadline: Instant) -> Result<Value> {
        let permit = self.acquire_pending(deadline).await?;
        let prepared = self.prepare_call(method, params)?;
        self.call_prepared(prepared, deadline, permit).await
    }

    /// Respond to a host request before its absolute deadline.
    pub async fn respond(&self, id: Value, result: Result<Value>, deadline: Instant) -> Result<()> {
        let mut response = match result {
            Ok(value) => RpcResponse::success(id, value),
            Err(error) => RpcResponse::failure(id, response_error(error)),
        };
        bound_response_diagnostics(&mut response);
        self.write_encoded(encode_frame(&response)?, deadline).await
    }

    fn prepare_call(&self, method: &str, params: Value) -> Result<PreparedCall> {
        let sequence = self
            .next_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .map_err(|_| Error::new(ErrorCode::Internal, "plugin request id space exhausted"))?;
        let id = format!("plugin-call-{sequence}");
        let request = RpcRequest {
            jsonrpc: "2.0".to_owned(),
            id: Value::String(id.clone()),
            method: method.to_owned(),
            params,
        };
        Ok(PreparedCall {
            id,
            encoded: encode_frame(&request)?,
        })
    }

    async fn acquire_pending(&self, deadline: Instant) -> Result<OwnedSemaphorePermit> {
        if *self.retired.borrow() {
            return Err(Error::new(
                ErrorCode::TransportClosed,
                "plugin peer is closed",
            ));
        }
        timeout_at(deadline, Arc::clone(&self.pending_slots).acquire_owned())
            .await
            .map_err(|_| timeout_error("plugin request capacity deadline elapsed"))?
            .map_err(|_| Error::new(ErrorCode::TransportClosed, "plugin peer is closed"))
    }

    async fn call_prepared(
        &self,
        prepared: PreparedCall,
        deadline: Instant,
        _permit: OwnedSemaphorePermit,
    ) -> Result<Value> {
        let (response_tx, response_rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock_recover();
            pending.insert(prepared.id.clone(), response_tx);
        }
        let _pending_guard = PendingGuard {
            pending: Arc::clone(&self.pending),
            id: prepared.id,
        };

        self.write_encoded(prepared.encoded, deadline).await?;
        timeout_at(deadline, response_rx)
            .await
            .map_err(|_| timeout_error("plugin response deadline elapsed"))?
            .map_err(|_| Error::new(ErrorCode::TransportClosed, "plugin response channel closed"))?
    }

    async fn write_encoded(&self, encoded: String, deadline: Instant) -> Result<()> {
        let (written_tx, written_rx) = oneshot::channel();
        timeout_at(
            deadline,
            self.writes.send(OutboundFrame {
                encoded,
                written: written_tx,
            }),
        )
        .await
        .map_err(|_| timeout_error("plugin write queue deadline elapsed"))?
        .map_err(|_| Error::new(ErrorCode::TransportClosed, "plugin writer is closed"))?;

        timeout_at(deadline, written_rx)
            .await
            .map_err(|_| timeout_error("plugin write deadline elapsed"))?
            .map_err(|_| Error::new(ErrorCode::TransportClosed, "plugin writer stopped"))?
    }

    /// Route one host response to its pending call. Returns whether the peer
    /// stays usable: a non-string id can never match a pending call (outbound
    /// ids are always `plugin-call-{seq}` strings), so the peer is
    /// non-conformant and every pending call fails at once with `unknown`
    /// instead of stranding until its deadline. Each failed call was already
    /// sent, so every effect stays uncertain.
    fn route_response(&self, response: RpcResponse) -> bool {
        let Some(id) = response.id.as_str() else {
            self.fail_pending(Error::new(
                ErrorCode::Unknown,
                "plugin response id is not a string",
            ));
            return false;
        };
        let sender = self.pending.lock_recover().remove(id);
        let Some(sender) = sender else {
            return true;
        };
        let result = match (response.result, response.error) {
            (Some(value), None) => Ok(value),
            (None, Some(error)) => Err(call_error(error)),
            _ => Err(Error::new(
                ErrorCode::InvalidResponse,
                "JSON-RPC response must contain exactly one result or error",
            )),
        };
        let _ = sender.send(result);
        true
    }

    pub fn retire(&self) {
        self.retired.send_replace(true);
        self.pending_slots.close();
        self.fail_pending(Error::new(
            ErrorCode::TransportClosed,
            "plugin peer is closed",
        ));
    }

    fn fail_pending(&self, error: Error) {
        let pending = {
            let mut pending = self.pending.lock_recover();
            std::mem::take(&mut *pending)
        };
        for (_, sender) in pending {
            let _ = sender.send(Err(error.clone()));
        }
    }
}

impl CommitSink {
    /// Create a commit sink bound to one host credential.
    pub fn new(client: PeerClient, credential: impl Into<String>) -> Self {
        Self {
            client,
            credential: credential.into(),
        }
    }

    /// Send a live sample independently of native event receipts.
    pub async fn update_session_usage(
        &self,
        request: SessionUsageSampleRequest,
        deadline: Instant,
    ) -> Result<()> {
        request.validate()?;
        let mut params = serde_json::to_value(request).map_err(|_| {
            Error::new(
                ErrorCode::Invalid,
                "session usage sample could not be encoded",
            )
        })?;
        params["credential"] = Value::String(self.credential.clone());
        let response = self.client.call("usage.sample", params, deadline).await?;
        let ack: SessionUsageSampleAck = serde_json::from_value(response).map_err(|_| {
            Error::new(
                ErrorCode::InvalidResponse,
                "invalid session usage acknowledgement",
            )
        })?;
        if !ack.accepted {
            return Err(Error::new(
                ErrorCode::Rejected,
                "session usage sample was not accepted",
            ));
        }
        Ok(())
    }

    /// Commit one complete event batch and validate its acknowledgement.
    pub async fn commit(&mut self, mut batch: SourceBatch, deadline: Instant) -> Result<BatchAck> {
        self.check_batch_events(&mut batch.events)?;
        let offered_count = batch.events.len();
        let expected_count = i64::try_from(offered_count)
            .map_err(|_| Error::new(ErrorCode::FrameTooLarge, "event batch is too large"))?;
        let offered_diagnostics = batch
            .events
            .iter()
            .filter(|event| event.kind == eliot_core::UNCLASSIFIED_NATIVE_EVENT)
            .count() as i64;
        let expected_cursor = batch.cursor.clone();
        let ack = self.put_batch(batch, deadline).await?;
        let actual_count = match (ack.first_seq, ack.last_seq) {
            (0, 0) => Some(0),
            (first, last) if first > 0 && last >= first => last
                .checked_sub(first)
                .and_then(|range| range.checked_add(1)),
            _ => None,
        };
        let refused_fields = &ack.refused_native_fields;
        if !(0..=offered_diagnostics).contains(&ack.dropped_unclassified)
            || refused_fields
                .last()
                .is_some_and(|last| *last >= offered_count)
            || !refused_fields.windows(2).all(|pair| pair[0] < pair[1])
            || actual_count != Some(expected_count - ack.dropped_unclassified)
            || ack.cursor != expected_cursor
        {
            return Err(self.lost_ack());
        }
        Ok(ack)
    }

    /// Persist a frozen Task batch independently of host availability.
    pub async fn retain_task(
        &self,
        mut batch: eliot_core::TaskSourceBatch,
        journal: &journal::Journal,
    ) -> Result<()> {
        self.check_batch_events(&mut batch.events)?;
        let digest = journal::digest(&batch_params(&batch)?)?;
        journal.source(journal::Batch::Task(batch), digest).await?;
        Ok(())
    }

    /// Publish a retained Task batch and advance the local receipt only after
    /// an exact Store acknowledgement.
    pub async fn publish_retained_task(
        &self,
        batch: eliot_core::TaskSourceBatch,
        frame: u64,
        digest: [u8; 32],
        journal: &journal::Journal,
        deadline: Instant,
    ) -> Result<BatchAck> {
        if journal::digest(&batch_params(&batch)?)? != digest {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Retained Task batch digest does not match its journal frame",
            ));
        }
        let cursor = batch.cursor.clone();
        let ack = self.put_batch(batch, deadline).await?;
        if ack.cursor != cursor
            || ack.first_seq < 0
            || ack.last_seq < ack.first_seq
            || (ack.first_seq == 0 && ack.last_seq != 0)
        {
            return Err(self.lost_ack());
        }
        journal.ack(frame, digest, &ack).await?;
        Ok(ack)
    }

    pub fn peer_retired(&self) -> bool {
        *self.client.retired.borrow()
    }

    fn check_batch_events(&self, events: &mut [eliot_core::NativeEvent]) -> Result<()> {
        if self.credential.len() > crate::protocol::MAX_CREDENTIAL_BYTES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "event credential exceeds its size limit",
            ));
        }
        for event in events.iter_mut() {
            if event.kind == "turn.completed" && event.data["final_text"].is_string() {
                bound_terminal_text(&mut event.data, MAX_EVENT_BYTES);
            }
            let encoded_data = serde_json::to_vec(&event.data)
                .map_err(|_| Error::new(ErrorCode::Internal, "event data could not be encoded"))?;
            if encoded_data.len() > MAX_EVENT_BYTES {
                return Err(Error::new(
                    ErrorCode::FrameTooLarge,
                    "event data exceeds the 64 KiB persisted-event limit",
                ));
            }
        }
        if events.is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "native event batch must contain at least one event",
            ));
        }

        Ok(())
    }

    async fn put_batch(&self, batch: impl Serialize, deadline: Instant) -> Result<BatchAck> {
        let mut params = batch_params(batch)?;
        let digest = journal::digest(&params)?;
        params["credential"] = Value::String(self.credential.clone());
        let prepared = self.client.prepare_call("events.put", params)?;
        let permit = self
            .client
            .acquire_pending(deadline)
            .await
            .map_err(|error| {
                if error.code == ErrorCode::Timeout {
                    Error::new(
                        ErrorCode::Busy,
                        "event batch could not enter the request queue",
                    )
                } else {
                    error
                }
            })?;
        let value = match self.client.call_prepared(prepared, deadline, permit).await {
            Ok(value) => value,
            Err(error) if is_definite_batch_rejection(error.code.as_str()) => {
                return Err(error.with_where("plugin.events.put"));
            }
            Err(_) => return Err(self.lost_ack()),
        };
        let received: [u8; 32] =
            serde_json::from_value(value["batch_digest"].clone()).map_err(|_| self.lost_ack())?;
        if received != digest {
            return Err(self.lost_ack());
        }
        serde_json::from_value(value).map_err(|_| self.lost_ack())
    }

    fn lost_ack(&self) -> Error {
        self.client.retire();
        Error::new(
            ErrorCode::Unknown,
            "event batch acknowledgement unavailable",
        )
    }
}

fn batch_params(batch: impl Serialize) -> Result<Value> {
    serde_json::to_value(batch)
        .map_err(|_| Error::new(ErrorCode::Invalid, "event batch could not be encoded"))
}

async fn writer_loop<W>(
    mut writer: FramedWrite<W, LinesCodec>,
    mut writes: mpsc::Receiver<OutboundFrame>,
    pending: PendingCalls,
) where
    W: AsyncWrite + Unpin + Send + 'static,
{
    while let Some(outbound) = writes.recv().await {
        let result = writer
            .send(outbound.encoded)
            .await
            .map_err(|_| Error::new(ErrorCode::TransportWrite, "plugin protocol write failed"));
        let failure = result.as_ref().err().cloned();
        let _ = outbound.written.send(result);
        if let Some(error) = failure {
            let pending_calls = {
                let mut pending = pending.lock_recover();
                std::mem::take(&mut *pending)
            };
            for (_, sender) in pending_calls {
                let _ = sender.send(Err(error.clone()));
            }
            return;
        }
    }
    let _ = SinkExt::<String>::close(&mut writer).await;
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.pending.lock_recover().remove(&self.id);
    }
}

fn decode_frame(line: &str) -> Result<Incoming> {
    decode_private_frame(line).map_err(|kind| {
        let (code, message) = match kind {
            DecodeErrorKind::InvalidJson => (-32700, "invalid JSON-RPC frame"),
            DecodeErrorKind::NotObject => (-32600, "JSON-RPC frame must be an object"),
            DecodeErrorKind::InvalidVersion => (-32600, "JSON-RPC version must be 2.0"),
            DecodeErrorKind::InvalidRequest => (-32600, "invalid JSON-RPC request"),
            DecodeErrorKind::InvalidRequestParams => {
                (-32602, "JSON-RPC request requires an id and object params")
            }
            DecodeErrorKind::InvalidResponse => (-32600, "invalid JSON-RPC response"),
            DecodeErrorKind::InvalidResponseShape => (
                -32600,
                "JSON-RPC response must contain exactly one result or error",
            ),
        };
        Error::new(ErrorCode::Invalid, message).with_protocol_reply_code(code)
    })
}

fn encode_frame<T: Serialize>(message: &T) -> Result<String> {
    encode_private_frame(message).map_err(|kind| match kind {
        EncodeErrorKind::Unencodable => {
            Error::new(ErrorCode::Internal, "JSON-RPC frame could not be encoded")
        }
        EncodeErrorKind::TooLarge => Error::new(
            ErrorCode::FrameTooLarge,
            "encoded JSON-RPC frame exceeds 1 MiB",
        ),
    })
}

fn response_error(error: Error) -> RpcError {
    let wire_code = error.protocol_reply_code().unwrap_or(-32000);
    let mut data = json!({"code": error.code});
    // Core serializes optional data using its shared encoded budget. A failed
    // optional conversion must never replace the primary code or message.
    // The typed failure location and origin ride along so the daemon can
    // report why and where without guessing from free text.
    if let Ok(encoded) = serde_json::to_value(&error) {
        for key in [
            "where",
            "origin",
            "origin_evidence",
            "exit_code",
            "ntstatus",
            "diagnostics",
        ] {
            if let Some(field) = encoded.get(key) {
                data[key] = field.clone();
            }
        }
    }
    RpcError {
        code: wire_code,
        message: *error.message,
        data: Some(data),
    }
}

fn call_error(error: RpcError) -> Error {
    let code = match error.data.as_ref().and_then(|data| data.get("code")) {
        None => ErrorCode::RpcError,
        Some(value) => match value.as_str().and_then(ErrorCode::decode_wire) {
            Some(code) => code,
            None => {
                return Error::new(ErrorCode::InvalidResponse, "invalid host RPC error code")
                    .with_received_rpc_code(error.code);
            }
        },
    };
    decode_error_diagnostics(Error::new(code, error.message), error.data.as_ref())
        .with_received_rpc_code(error.code)
}

fn decode_error_diagnostics(primary: Error, data: Option<&Value>) -> Error {
    let Some(data) = data else {
        return primary;
    };
    // Core's deserializer validates sources/counts/shapes and omits malformed
    // optional data. Mandatory fields here are our already-decoded originals.
    let mut value = json!({
        "code": primary.code,
        "message": primary.message,
    });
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
    serde_json::from_value(value).unwrap_or(primary)
}

fn bound_response_diagnostics(response: &mut RpcResponse) {
    let Some(error) = response.error.as_mut() else {
        return;
    };
    let primary = call_error(error.clone());
    let mut diagnostics = primary.diagnostics;
    let Some(data) = error.data.as_mut().and_then(Value::as_object_mut) else {
        return;
    };
    data.remove("diagnostics");
    if diagnostics.is_empty() {
        return;
    }
    let base = serde_json::to_vec(&*response).map_or(usize::MAX, |bytes| bytes.len());
    let budget = MAX_FRAME_BYTES
        .saturating_sub(1)
        .saturating_sub(base.saturating_add(",\"diagnostics\":".len()))
        .min(MAX_STDERR_DIAGNOSTIC_BYTES);
    bound_stderr_diagnostics(&mut diagnostics, budget);
    if !diagnostics.is_empty()
        && let Ok(encoded) = serde_json::to_value(diagnostics)
        && let Some(error) = response.error.as_mut()
        && let Some(data) = error.data.as_mut().and_then(Value::as_object_mut)
    {
        data.insert("diagnostics".to_owned(), encoded);
    }
}

fn timeout_error(message: &str) -> Error {
    Error::new(ErrorCode::Timeout, message)
}

/// `events.put` errors that prove the batch was never committed.
pub fn is_definite_batch_rejection(code: &str) -> bool {
    matches!(
        code,
        "rejected"
            | "busy"
            | "frame_too_large"
            | "secret_in_payload"
            | "invalid"
            | "not_allowed"
            | "stale_generation"
    )
}

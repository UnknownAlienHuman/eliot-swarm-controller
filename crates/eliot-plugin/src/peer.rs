use crate::protocol::{
    DecodeErrorKind, EncodeErrorKind, HookEvent, HookResponse, MAX_EVENT_BYTES, MAX_FRAME_BYTES,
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
pub mod task_source;

const WRITE_QUEUE_CAPACITY: usize = 16;
const MAX_PENDING_CALLS: usize = 16;
const STORE_RECOVERY_RETRY: Duration = Duration::from_secs(1);

/// One attachment driver per Runtime. The driver decides expiry even while
/// dispatch is busy. Only the adapter settles native work and retires it.
pub struct AttachmentDriver {
    peer: watch::Sender<Option<PeerClient>>,
    retiring_writer: Option<tokio::task::JoinHandle<()>>,
    limits: watch::Receiver<eliot_core::RuntimeDeadlines>,
    expired: watch::Sender<Option<Result<()>>>,
}

#[derive(Clone)]
pub struct RuntimeAttachment {
    pub peer: watch::Receiver<Option<PeerClient>>,
    pub deadlines: watch::Sender<eliot_core::RuntimeDeadlines>,
    expired: watch::Receiver<Option<Result<()>>>,
}

impl RuntimeAttachment {
    pub fn channel() -> (AttachmentDriver, Self) {
        let (peer, current) = watch::channel(None);
        let (deadlines, limits) = watch::channel(eliot_core::RuntimeDeadlines::from(
            &eliot_core::api::LimitsDefinition::default(),
        ));
        let (expired, outcome) = watch::channel(None);
        (
            AttachmentDriver {
                peer,
                retiring_writer: None,
                limits,
                expired,
            },
            Self {
                peer: current,
                deadlines,
                expired: outcome,
            },
        )
    }

    pub async fn wait_for_loss(&self) -> Result<()> {
        let mut outcome = self.expired.clone();
        outcome
            .wait_for(Option::is_some)
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::TransportClosed,
                    "Runtime attachment monitor closed",
                )
            })?
            .clone()
            .expect("expiry checked")
    }

    pub async fn wait_if_detached(attachment: Option<&Self>) -> Result<()> {
        match attachment {
            Some(attachment) => attachment.wait_for_loss().await,
            None => std::future::pending().await,
        }
    }
}

impl AttachmentDriver {
    /// Start a fresh interval only at the transition to no peer. Rejected
    /// handshakes and admission of the start limits keep the same origin.
    pub async fn accept<T>(&mut self, next: impl Future<Output = Result<T>>) -> Result<T> {
        // Join the aborted writer before reattaching, but charge that wait
        // to the loss interval that began when the reader retired the peer.
        let writer = self.retiring_writer.take();
        let reconnect = async move {
            if let Some(writer) = writer {
                let _ = writer.await;
            }
            next.await
        };
        let expiry = match self.wait_for_attachment(reconnect).await {
            Ok(Some(result)) => return result,
            Ok(None) => Ok(()),
            Err(error) => Err(error),
        };
        self.expired.send_replace(Some(expiry));
        // Keep the driver's select branch alive until settlement finishes.
        std::future::pending().await
    }

    async fn wait_for_attachment<T>(&mut self, next: impl Future<Output = T>) -> Result<Option<T>> {
        #[cfg(windows)]
        let since = crate::native_transport::process_birth_boundary();
        #[cfg(not(windows))]
        let since = std::time::Instant::now();
        self.peer.send_replace(None);
        tokio::pin!(next);
        let mut ready = None;
        #[cfg(windows)]
        let since = since?;
        loop {
            let bound = self.limits.borrow_and_update().daemon_loss_ms;
            #[cfg(windows)]
            let elapsed = crate::native_transport::process_birth_boundary()?
                .checked_sub(since)
                .ok_or_else(|| Error::new(ErrorCode::Unknown, "Active Runtime clock regressed"))?
                / 10_000;
            #[cfg(not(windows))]
            let elapsed = u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX);
            if elapsed >= bound {
                return Ok(None);
            }
            // A completed handshake can race the timer, including when
            // both woke during a long poll. Check active time first.
            if ready.is_some() {
                return Ok(ready);
            }
            let wake = Instant::now()
                .checked_add(Duration::from_millis(bound - elapsed))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "Runtime daemon-loss bound exceeds the local timer range",
                    )
                })?;
            tokio::select! {
                biased;
                changed = self.limits.changed() => changed.map_err(|_| Error::new(ErrorCode::TransportClosed, "Runtime deadline source closed"))?,
                () = crate::retry::wait_until(Some(wake)) => {}
                result = &mut next => ready = Some(result),
            }
        }
    }

    pub async fn forward<R: AsyncRead + Unpin>(
        &mut self,
        mut peer: Peer<R>,
        requests: mpsc::Sender<(RpcRequest, PeerClient)>,
    ) {
        self.peer.send_replace(Some(peer.client()));
        peer.forward_until_retired(requests).await;
        self.retiring_writer = Some(peer.writer_task);
    }
}

/// Outcome of a low-priority snapshot that yields to the next host request.
pub enum SnapshotDispatch<T, R = RpcRequest> {
    Ready(T),
    Preempted(Option<R>),
}

/// Outcome of one poll of a long dispatch against host control traffic.
/// The caller loops: `Busy` answers the message and polls again, keeping
/// the pinned dispatch alive; the other outcomes end the wait.
pub enum ControlPoll<T, R> {
    /// The dispatch finished.
    Ready(T),
    /// A control request arrived; drop the dispatch, answer it, and
    /// retain the control request. `None` means the request channel
    /// closed: end the loop.
    Preempted(Option<R>),
    /// A non-control request arrived while busy; answer it Busy and
    /// keep waiting on the dispatch.
    Busy(R),
}

/// Poll one long dispatch against the host request queue: agent.stop,
/// shutdown, and agent interrupt preempt it. The caller owns responding
/// so each adapter keeps its own client and deadlines.
pub async fn poll_control<F, R>(
    requests: &mut mpsc::Receiver<R>,
    task: std::pin::Pin<&mut F>,
    is_control: impl Fn(&R) -> bool,
) -> ControlPoll<F::Output, R>
where
    F: Future,
{
    tokio::select! {
        biased;
        next = requests.recv() => match next {
            Some(request) if is_control(&request) => ControlPoll::Preempted(Some(request)),
            Some(request) => ControlPoll::Busy(request),
            None => ControlPoll::Preempted(None),
        },
        result = task => ControlPoll::Ready(result),
    }
}

/// Control requests that preempt a long dispatch: stop, shutdown, and
/// interrupt. Everything else waits its turn.
pub fn is_control_request(request: &RpcRequest) -> bool {
    request.method == "agent.stop"
        || request.method == "shutdown"
        || (request.method == "agent.command"
            && serde_json::from_value::<crate::protocol::AgentCommandParams>(
                request.params.clone(),
            )
            .is_ok_and(|params| params.verb == crate::protocol::AgentCommandVerb::Interrupt))
}

/// True for an agent.command compact verb: the long dispatch that must
/// yield to host control instead of blocking it behind a deadline.
pub fn is_compact_command(request: &RpcRequest) -> bool {
    request.method == "agent.command"
        && serde_json::from_value::<crate::protocol::AgentCommandParams>(request.params.clone())
            .is_ok_and(|params| params.verb == crate::protocol::AgentCommandVerb::Compact)
}

/// Poll one snapshot concurrently with the host request queue. A control
/// arriving first cancels the readback future so the adapter can serve it.
pub async fn preemptible_snapshot<F, R>(
    requests: &mut mpsc::Receiver<R>,
    snapshot: F,
) -> SnapshotDispatch<F::Output, R>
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
    writer_task: tokio::task::JoinHandle<()>,
}

/// Cloneable handle for plugin-originated requests and host responses.
#[derive(Clone)]
pub struct PeerClient {
    writes: mpsc::Sender<OutboundFrame>,
    pending: PendingCalls,
    pending_slots: Arc<Semaphore>,
    next_id: Arc<AtomicU64>,
    retired: watch::Sender<bool>,
    attachment: Option<watch::Receiver<Option<PeerClient>>>,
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
    agent_journal: Option<AgentJournalSource>,
    agent_publication: Option<AgentPublication>,
}

// The journal is the only batch queue. This watch carries only the prefix
// available to its sole writer and the caller's one exact synchronous ticket.
#[derive(Clone, Default)]
struct AgentOffer {
    through: u64,
    wait: Option<([u8; 32], AgentAckExpectation)>,
}

#[derive(Clone, Default)]
pub struct AgentPublicationState {
    acknowledged: u64,
    receipt: Option<(u64, Result<BatchAck>)>,
    failure: Option<Error>,
}

impl AgentPublicationState {
    pub async fn wait_for_failure(receiver: &mut watch::Receiver<Self>) -> Error {
        let result = receiver.wait_for(|state| state.failure.is_some()).await;
        match result {
            Ok(state) => state.failure.clone().expect("failure matched"),
            Err(_) => Error::new(ErrorCode::Unknown, "Runtime source publisher closed"),
        }
    }
}

struct AgentPublication {
    offer: watch::Sender<AgentOffer>,
    state: watch::Receiver<AgentPublicationState>,
    worker: tokio::task::JoinHandle<()>,
}

impl Drop for AgentPublication {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

#[derive(Clone)]
struct AgentJournalSource {
    journal: journal::Journal,
    daemon: watch::Receiver<Option<PeerClient>>,
    policy: eliot_core::SecretPolicy,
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
            attachment: None,
        };
        let reader = FramedRead::new(
            reader,
            LinesCodec::new_with_max_length(MAX_FRAME_BYTES.saturating_sub(1)),
        );

        Self {
            reader,
            client,
            writer_task,
        }
    }

    /// Clone the handle used to send plugin requests and host responses.
    pub fn client(&self) -> PeerClient {
        self.client.clone()
    }

    /// Forward host requests to an attachment owner while retaining the exact
    /// client for the connection that received each request.
    pub async fn forward_requests(mut self, requests: mpsc::Sender<(RpcRequest, PeerClient)>) {
        self.forward_until_retired(requests).await;
        let _ = self.writer_task.await;
    }

    async fn forward_until_retired(&mut self, requests: mpsc::Sender<(RpcRequest, PeerClient)>) {
        while let Some(request) = self.next_request().await {
            // The only reader must keep routing replies and observing EOF
            // even when the adapter cannot drain its bounded request queue.
            match requests.try_send((request, self.client.clone())) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Closed(_)) => break,
                Err(mpsc::error::TrySendError::Full((request, _))) => {
                    let error = Error::new(ErrorCode::Busy, "plugin request queue is full");
                    if !self.try_reject(request.id, error) {
                        break;
                    }
                }
            }
        }
        self.client.retire();
        self.writer_task.abort();
    }

    // Reader-side refusals cannot wait for the writer either. If even the
    // refusal cannot be queued, close this peer instead of losing the reply.
    fn try_reject(&self, id: Value, error: Error) -> bool {
        let Ok(encoded) = encode_frame(&RpcResponse::failure(id, response_error(error))) else {
            return false;
        };
        let (written, _) = oneshot::channel();
        self.client
            .writes
            .try_send(OutboundFrame { encoded, written })
            .is_ok()
    }

    /// Read until one host request arrives, routing response frames to pending calls.
    pub async fn next_request(&mut self) -> Option<RpcRequest> {
        let mut retired = self.client.retired.subscribe();
        loop {
            let frame = tokio::select! {
                biased;
                _ = retired.wait_for(|retired| *retired) => return None,
                _ = self.client.writes.closed() => return None,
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
                            if !self.try_reject(Value::Null, error) {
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
    /// A standalone host owns its stdin reader until dispatch exits.
    pub async fn serve_stdio<F: Future<Output = Result<()>>>(
        run: impl FnOnce(mpsc::Receiver<(RpcRequest, PeerClient)>) -> F,
    ) -> Result<()> {
        let (tx, requests) = mpsc::channel(16);
        let reader = tokio::spawn(Self::stdio().forward_requests(tx));
        let result = run(requests).await;
        reader.abort();
        let _ = reader.await;
        result
    }

    /// Connect the Eliot plugin peer to the process's stdin and stdout.
    pub fn stdio() -> Self {
        Self::from_io(stdin(), stdout())
    }
}

impl PeerClient {
    /// Route plugin-originated calls to the daemon currently attached to the
    /// same Runtime. Request responses still use their exact inbound peer.
    pub fn following(mut self, attachment: watch::Receiver<Option<PeerClient>>) -> Self {
        self.attachment = Some(attachment);
        self
    }

    pub fn is_retired(&self) -> bool {
        match &self.attachment {
            Some(attachment) => attachment
                .borrow()
                .as_ref()
                .is_none_or(|peer| *peer.retired.borrow()),
            None => *self.retired.borrow(),
        }
    }

    /// Send a plugin-originated request and await its matching host response.
    pub async fn call(&self, method: &str, params: Value, deadline: Instant) -> Result<Value> {
        let attached;
        let peer = if let Some(attachment) = &self.attachment {
            attached = attachment.borrow().clone().ok_or_else(|| {
                Error::new(
                    ErrorCode::TransportClosed,
                    "Runtime has no daemon attachment",
                )
            })?;
            &attached
        } else {
            self
        };
        let permit = peer.acquire_pending(deadline).await?;
        let prepared = peer.prepare_call(method, params)?;
        peer.call_prepared(prepared, deadline, permit).await
    }

    /// Send an authenticated hook event to the host and decode its response.
    /// The credential is carried only in the private RPC envelope.
    pub async fn hook_event(
        &self,
        event: HookEvent,
        credential: &str,
        deadline: Instant,
    ) -> Result<HookResponse> {
        let params = serde_json::to_value(event)
            .map_err(|_| Error::new(ErrorCode::Internal, "hook event could not be encoded"))?;
        let Value::Object(mut params) = params else {
            return Err(Error::new(
                ErrorCode::Internal,
                "hook event was not an object",
            ));
        };
        params.insert(
            "credential".to_owned(),
            Value::String(credential.to_owned()),
        );
        let response = self
            .call("hook.event", Value::Object(params), deadline)
            .await?;
        serde_json::from_value(response)
            .map_err(|_| Error::new(ErrorCode::Invalid, "hook response was malformed"))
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
        let _ = sender.send(response.into_result().map_err(call_error));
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
            agent_journal: None,
            agent_publication: None,
        }
    }

    pub fn bind_agent_journal(
        &mut self,
        journal: journal::Journal,
        daemon: watch::Receiver<Option<PeerClient>>,
        policy: eliot_core::SecretPolicy,
    ) {
        self.client = self.client.clone().following(daemon.clone());
        self.agent_journal = Some(AgentJournalSource {
            journal,
            daemon,
            policy,
        });
    }

    /// Start the sole FIFO before reading native frames. Never bypass an
    /// unresolved journal prefix by switching to synchronous publication.
    pub fn start_agent_publication(
        &mut self,
        wire_budget: std::time::Duration,
    ) -> Option<watch::Receiver<AgentPublicationState>> {
        if let Some(publication) = &self.agent_publication {
            return Some(publication.state.clone());
        }
        let source = self.agent_journal.as_ref()?.clone();
        let sink = Self::new(self.client.clone(), self.credential.clone());
        let (offer, offers) = watch::channel(AgentOffer::default());
        let (state, report) = watch::channel(AgentPublicationState::default());
        let worker = tokio::spawn(async move {
            if let Err(error) = sink
                .publish_agent_fifo(&source, offers, &state, wire_budget)
                .await
            {
                state.send_modify(|state| state.failure = Some(error));
            }
        });
        self.agent_publication = Some(AgentPublication {
            offer,
            state: report.clone(),
            worker,
        });
        Some(report)
    }

    /// Capture a prefix for a command caller without stalling the native reader.
    pub fn publication_barrier(&self) -> impl Future<Output = Result<()>> + Send + 'static {
        let target = self
            .agent_publication
            .as_ref()
            .map(|publisher| (publisher.offer.borrow().through, publisher.state.clone()));
        async move {
            let Some((through, mut state)) = target else {
                return Ok(());
            };
            let report = state
                .wait_for(|report| report.acknowledged >= through || report.failure.is_some())
                .await
                .map_err(|_| Error::new(ErrorCode::Unknown, "Runtime source publisher closed"))?;
            if report.acknowledged >= through {
                Ok(())
            } else {
                Err(report
                    .failure
                    .clone()
                    .expect("publisher failed before the barrier"))
            }
        }
    }

    /// An observation carries no inline decision. Only the journal owns its bytes.
    pub(crate) async fn record_agent_batch(
        &mut self,
        mut batch: SourceBatch,
        deadline: Instant,
    ) -> Result<Option<BatchAck>> {
        let (Some(source), Some(publication), true) = (
            &self.agent_journal,
            &self.agent_publication,
            is_agent_observation(&batch),
        ) else {
            let ack = self.commit(batch, deadline).await?;
            require_no_refused_fields(&ack)?;
            return Ok(Some(ack));
        };
        if let Some(error) = publication.state.borrow().failure.clone() {
            return Err(error);
        }
        self.check_batch_events(&mut batch.events)?;
        let (frame, _, _) = self.retain_for_publication(source, batch).await?;
        publication.offer.send_replace(AgentOffer {
            through: frame,
            wait: None,
        });
        Ok(None)
    }

    async fn retain_for_publication(
        &self,
        source: &AgentJournalSource,
        batch: SourceBatch,
    ) -> Result<(u64, [u8; 32], Value)> {
        let retained = Self::retain_producer_agent_batch(source, batch).await;
        if let Err(error) = &retained
            && error.failure_where.as_deref() == Some(journal::CAPACITY_LOCATION)
            && let Some(peer) = source
                .daemon
                .borrow()
                .clone()
                .filter(|peer| !peer.is_retired())
        {
            let credential = self.credential.clone();
            tokio::spawn(async move {
                let _ = peer
                    .call(
                        journal::CAPACITY_REPORT,
                        serde_json::json!({"credential": credential}),
                        Instant::now() + std::time::Duration::from_secs(2),
                    )
                    .await;
            });
        }
        retained
    }

    async fn publish_agent_fifo(
        &self,
        source: &AgentJournalSource,
        mut offers: watch::Receiver<AgentOffer>,
        state: &watch::Sender<AgentPublicationState>,
        wire_budget: std::time::Duration,
    ) -> Result<()> {
        loop {
            let offer = offers.borrow_and_update().clone();
            for (frame, digest, entry) in source.journal.pending_agent_prefix(offer.through).await?
            {
                let batch = match entry {
                    journal::Batch::Agent { batch, .. } | journal::Batch::Child { batch, .. } => {
                        batch
                    }
                    journal::Batch::Task(_) => {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Runtime Agent journal contains a Task batch",
                        ));
                    }
                };
                let waiting = frame == offer.through && offer.wait.is_some();
                let expected = if waiting {
                    let (expected_digest, expected) = offer
                        .wait
                        .clone()
                        .expect("synchronous frame has an expectation");
                    if expected_digest != digest {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Runtime source receipt ticket digest changed",
                        ));
                    }
                    expected
                } else if is_agent_observation(&batch) {
                    AgentAckExpectation::from_batch(&batch)
                } else {
                    // A prior process did not retain the pre-redaction
                    // expectation. Do not skip or discharge its control frame.
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Runtime Agent journal has an unsettled control batch without its live receipt waiter",
                    ));
                };
                let params = batch_params(&batch)?;
                if journal::digest(&params)? != digest {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Runtime Agent journal batch digest changed",
                    ));
                }
                let ack = self
                    .publish_with_recovery(
                        Some((source, frame)),
                        digest,
                        params,
                        Instant::now() + wire_budget,
                        Some(wire_budget),
                    )
                    .await;
                match ack {
                    Ok(ack) => {
                        let settled = async {
                            expected.validate(&self.client, &ack)?;
                            source.journal.ack(frame, digest, &ack).await
                        }
                        .await;
                        if let Err(error) = settled {
                            if waiting {
                                state.send_modify(|state| {
                                    state.receipt = Some((frame, Err(error.clone())))
                                });
                            }
                            return Err(error);
                        }
                        if !waiting {
                            require_no_refused_fields(&ack)?;
                        }
                        state.send_modify(|state| {
                            state.acknowledged = frame;
                            if waiting {
                                state.receipt = Some((frame, Ok(ack)));
                            }
                        });
                    }
                    Err(error)
                        if waiting
                            && error.failure_where.as_deref() == Some("plugin.events.put") =>
                    {
                        state.send_modify(|state| state.receipt = Some((frame, Err(error))));
                    }
                    Err(error) => {
                        if waiting {
                            state.send_modify(|state| {
                                state.receipt = Some((frame, Err(error.clone())))
                            });
                        }
                        return Err(error);
                    }
                }
            }
            if offers.changed().await.is_err() {
                return Ok(());
            }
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
        let expected = AgentAckExpectation::from_batch(&batch);
        if let (Some(source), Some(publication)) = (&self.agent_journal, &self.agent_publication) {
            let mut state = publication.state.clone();
            if let Some(error) = state.borrow().failure.clone() {
                return Err(error);
            }
            let (frame, digest, _) = self.retain_for_publication(source, batch).await?;
            publication.offer.send_replace(AgentOffer {
                through: frame,
                wait: Some((digest, expected)),
            });
            let state = timeout_at(
                deadline,
                state.wait_for(|state| {
                    state
                        .receipt
                        .as_ref()
                        .is_some_and(|(delivered, _)| *delivered == frame)
                        || state.failure.is_some()
                }),
            )
            .await
            .map_err(|_| Error::new(ErrorCode::Unknown, "Runtime source barrier timed out"))?
            .map_err(|_| Error::new(ErrorCode::Unknown, "Runtime source publisher closed"))?;
            return match &state.receipt {
                Some((delivered, receipt)) if *delivered == frame => receipt.clone(),
                _ => Err(Error::new(
                    ErrorCode::Unknown,
                    "Runtime Agent source barrier did not receive its own acknowledgement",
                )),
            };
        }
        let (ack, retained) = match &self.agent_journal {
            Some(source) => {
                let (frame, digest, params) =
                    Self::retain_producer_agent_batch(source, batch).await?;
                let ack = self
                    .publish_with_recovery(Some((source, frame)), digest, params, deadline, None)
                    .await?;
                (ack, Some((&source.journal, frame, digest)))
            }
            None => (self.put_batch(batch, deadline).await?, None),
        };
        expected.validate(&self.client, &ack)?;
        if let Some((journal, frame, digest)) = retained {
            journal.ack(frame, digest, &ack).await?;
        }
        Ok(ack)
    }

    async fn retain_producer_agent_batch(
        source: &AgentJournalSource,
        mut batch: SourceBatch,
    ) -> Result<(u64, [u8; 32], Value)> {
        let policy = &source.policy;
        if [&batch.agent_id, &batch.batch_id, &batch.source]
            .into_iter()
            .chain(batch.cursor.iter())
            .any(|field| policy.contains_sensitive_output(field))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Runtime source binding contains a credential",
            ));
        }
        for event in &mut batch.events {
            if policy.contains_sensitive_output(&event.native_id)
                || policy.contains_sensitive_output(&event.kind)
                || policy.contains_native_key(&event.data)
                || (event.kind == "request.opened"
                    && ["request_id", "turn_id"].iter().any(|key| {
                        event.data[*key]
                            .as_str()
                            .is_some_and(|id| policy.contains_sensitive_output(id))
                    }))
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Runtime source metadata contains a credential",
                ));
            }
            policy.redact_values(&mut event.data);
        }
        let params = batch_params(&batch)?;
        let digest = journal::digest(&params)?;
        let frame = source.journal.retain_agent_source(batch, digest).await?;
        Ok((frame, digest, params))
    }

    async fn publish_with_recovery(
        &self,
        agent: Option<(&AgentJournalSource, u64)>,
        digest: [u8; 32],
        mut params: Value,
        deadline: Instant,
        background_budget: Option<Duration>,
    ) -> Result<BatchAck> {
        let mut daemon = agent.map(|(source, frame)| {
            params["runtime_source_frame"] = Value::from(frame);
            source.daemon.clone()
        });
        let mut retry_child_gap = agent.is_some();
        let attached = |peer: &Option<PeerClient>| peer.as_ref().is_some_and(|p| !p.is_retired());
        loop {
            let client = match &mut daemon {
                Some(daemon) => {
                    let connected = daemon.wait_for(attached);
                    // Only the FIFO can outlive a caller's request deadline.
                    // Daemon downtime never consumes its next wire attempt.
                    match background_budget {
                        Some(_) => connected.await,
                        None => timeout_at(deadline, connected)
                            .await
                            .map_err(|_| timeout_error("Runtime attachment deadline elapsed"))?,
                    }
                    .map_err(|_| {
                        Error::new(ErrorCode::TransportClosed, "Runtime attachment closed")
                    })?
                    .clone()
                    .expect("matched attached peer")
                }
                None => self.client.clone(),
            };
            let deadline = background_budget.map_or(deadline, |budget| Instant::now() + budget);
            if Instant::now() >= deadline {
                return Err(timeout_error("event batch publication deadline elapsed"));
            }
            let error = match client
                .put_prepared_batch(&self.credential, params.clone(), digest, deadline)
                .await
            {
                Ok(ack) => return Ok(ack),
                Err(error) if store_writer_recovering(&error) => error,
                Err(error) if retry_child_gap && child_gap_pending(&error) => {
                    retry_child_gap = false;
                    error
                }
                Err(error) => {
                    if let Some((source, frame)) = agent {
                        if error.failure_where.as_deref() == Some("plugin.events.put") {
                            source.journal.reject(frame, digest).await?;
                        } else if client.is_retired()
                            && (error.code == ErrorCode::TransportClosed
                                || (background_budget.is_some()
                                    && matches!(
                                        error.code,
                                        ErrorCode::Unknown | ErrorCode::TransportWrite
                                    )))
                        {
                            continue;
                        }
                    }
                    return Err(error);
                }
            };
            let wake = Instant::now() + STORE_RECOVERY_RETRY;
            if background_budget.is_none() && wake >= deadline {
                return Err(error);
            }
            crate::retry::wait_until(Some(wake)).await;
        }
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
        let params = batch_params(&batch)?;
        if journal::digest(&params)? != digest {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Retained Task batch digest does not match its journal frame",
            ));
        }
        let cursor = batch.cursor.clone();
        let ack = self
            .publish_with_recovery(None, digest, params, deadline, None)
            .await?;
        if ack.cursor != cursor
            || ack.first_seq < 0
            || ack.last_seq < ack.first_seq
            || (ack.first_seq == 0 && ack.last_seq != 0)
        {
            return Err(self.client.lost_batch_ack());
        }
        journal.ack(frame, digest, &ack).await?;
        Ok(ack)
    }

    pub fn peer_retired(&self) -> bool {
        self.client.is_retired()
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
        let params = batch_params(batch)?;
        let digest = journal::digest(&params)?;
        self.client
            .put_prepared_batch(&self.credential, params, digest, deadline)
            .await
    }
}

#[derive(Clone)]
struct AgentAckExpectation {
    offered_count: usize,
    offered_diagnostics: i64,
    agent_id: String,
    generation: i64,
    request_id: Option<String>,
    turn_id: Option<String>,
    native_wake: bool,
    expected_cursor: Option<String>,
}

impl AgentAckExpectation {
    fn from_batch(batch: &SourceBatch) -> Self {
        let offered_count = batch.events.len();
        let offered_diagnostics = batch
            .events
            .iter()
            .filter(|event| event.kind == eliot_core::UNCLASSIFIED_NATIVE_EVENT)
            .count() as i64;
        // Freeze control evidence from the offered batch, before producer
        // redaction or transport. A control ACK is not just a seq range.
        let agent_id = batch.agent_id.clone();
        let generation = batch.generation;
        let (request_id, turn_id, native_wake) = match batch.events.as_slice() {
            [event] => (
                (event.kind == "request.opened")
                    .then(|| event.data["request_id"].as_str().map(str::to_owned))
                    .flatten(),
                event.data["turn_id"].as_str().map(str::to_owned),
                event.kind == "turn.started"
                    && event.data["native_trigger"].is_string()
                    && event.data["command_id"].is_null(),
            ),
            _ => (None, None, false),
        };
        let expected_cursor = batch.cursor.clone();
        Self {
            offered_count,
            offered_diagnostics,
            agent_id,
            generation,
            request_id,
            turn_id,
            native_wake,
            expected_cursor,
        }
    }

    fn validate(&self, client: &PeerClient, ack: &BatchAck) -> Result<()> {
        let expected_count = i64::try_from(self.offered_count)
            .map_err(|_| Error::new(ErrorCode::FrameTooLarge, "event batch is too large"))?;
        let actual_count = match (ack.first_seq, ack.last_seq) {
            (0, 0) => Some(0),
            (first, last) if first > 0 && last >= first => last
                .checked_sub(first)
                .and_then(|range| range.checked_add(1)),
            _ => None,
        };
        let refused_fields = &ack.refused_native_fields;
        if !(0..=self.offered_diagnostics).contains(&ack.dropped_unclassified)
            || refused_fields
                .last()
                .is_some_and(|last| *last >= self.offered_count)
            || !refused_fields.windows(2).all(|pair| pair[0] < pair[1])
            || actual_count != Some(expected_count - ack.dropped_unclassified)
            || ack.cursor != self.expected_cursor
        {
            return Err(client.lost_batch_ack());
        }
        if ack.permission_refusal.as_ref().is_some_and(|refusal| {
            refusal.agent_id != self.agent_id
                || refusal.generation != self.generation
                || self.request_id.as_deref() != Some(refusal.request_id.as_str())
                || self.turn_id.as_deref() != Some(refusal.turn_id.as_str())
        }) || ack.native_wake_cancel.as_ref().is_some_and(|cancel| {
            !self.native_wake || self.turn_id.as_deref() != Some(cancel.turn_id.as_str())
        }) {
            return Err(Error::new(
                ErrorCode::Unknown,
                "native event acknowledgement binding is invalid",
            ));
        }
        Ok(())
    }
}

fn is_agent_observation(batch: &SourceBatch) -> bool {
    batch.events.iter().all(|event| {
        !matches!(event.kind.as_str(), "session.ready" | "session.ended")
            && !(event.kind == "turn.started" && event.data["native_trigger"].is_string())
    })
}

fn require_no_refused_fields(ack: &BatchAck) -> Result<()> {
    if !ack.refused_native_fields.is_empty() {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "Store refused an unbindable native event field",
        )
        .with_where("plugin.events.put"));
    }
    Ok(())
}

impl PeerClient {
    async fn put_prepared_batch(
        &self,
        credential: &str,
        mut params: Value,
        digest: [u8; 32],
        deadline: Instant,
    ) -> Result<BatchAck> {
        params["credential"] = Value::from(credential);
        let prepared = self.prepare_call("events.put", params)?;
        let permit = self.acquire_pending(deadline).await.map_err(|error| {
            if error.code == ErrorCode::Timeout {
                Error::new(
                    ErrorCode::Busy,
                    "event batch could not enter the request queue",
                )
            } else {
                error
            }
        })?;
        let value = match self.call_prepared(prepared, deadline, permit).await {
            Ok(value) => value,
            Err(error) if store_writer_recovering(&error) => return Err(error),
            Err(error) if child_gap_pending(&error) => return Err(error),
            Err(error) if is_definite_batch_rejection(error.code.as_str()) => {
                return Err(error.with_where("plugin.events.put"));
            }
            Err(_) => return Err(self.lost_batch_ack()),
        };
        let received: [u8; 32] = serde_json::from_value(value["batch_digest"].clone())
            .map_err(|_| self.lost_batch_ack())?;
        if received != digest {
            return Err(self.lost_batch_ack());
        }
        serde_json::from_value(value).map_err(|_| self.lost_batch_ack())
    }

    fn lost_batch_ack(&self) -> Error {
        self.retire();
        Error::new(
            ErrorCode::Unknown,
            "event batch acknowledgement unavailable",
        )
    }
}

fn store_writer_recovering(error: &Error) -> bool {
    error.code == ErrorCode::Unavailable
        && error.failure_where.as_deref() == Some(eliot_core::STORE_WRITER_RECOVERING)
}

/// The child batch has no receipt and its secondary gap did not settle.
/// The producer leaves the exact Runtime journal frame pending for replay.
pub const CHILD_GAP_PENDING_LOCATION: &str = "plugin.events.put.child_gap_pending";

fn child_gap_pending(error: &Error) -> bool {
    error.failure_where.as_deref() == Some(CHILD_GAP_PENDING_LOCATION)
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
    let Some(error) = response.error_mut() else {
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
        && let Some(error) = response.error_mut()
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

#[cfg(test)]
mod runtime_receipt_tests {
    use super::*;
    use eliot_core::{ExecutionScope, NativeEvent, SecretPolicy};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct JournalFile(std::path::PathBuf);

    impl Drop for JournalFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    // Exercise the actual publisher and disk journal with a deterministic
    // wire boundary. The synthetic host is not a Store or Stop proof.
    #[tokio::test]
    async fn task_lost_ack_preserves_the_original_frame_across_reopen() {
        let scope = eliot_core::CommandScope {
            op_id: ulid::Ulid::generate().to_string(),
            task: ulid::Ulid::generate().to_string(),
            rev: 1,
            r#gen: 1,
            attempt_id: ulid::Ulid::generate().to_string(),
        };
        let binding = journal::Binding::from(&scope);
        let path = JournalFile(binding.path(&std::env::temp_dir()).unwrap());
        let retained = journal::Journal::open(path.0.clone(), binding.clone(), true)
            .await
            .unwrap()
            .unwrap();
        let batch = eliot_core::TaskSourceBatch {
            scope,
            batch_id: ulid::Ulid::generate().to_string(),
            events: vec![NativeEvent {
                kind: "turn.completed".to_owned(),
                native_id: "fixture-native-event".to_owned(),
                data: json!({"turn_id":"fixture-turn","outcome":"success"}),
                ts: None,
            }],
            cursor: Some("fixture-cursor".to_owned()),
        };
        let digest = journal::digest(&batch_params(&batch).unwrap()).unwrap();
        let mut wire_id = None;
        let mut frame_id = None;
        let mut retained = retained;
        for acknowledge in [false, true] {
            let (plugin_io, host_io) = tokio::io::duplex(64 * 1024);
            let (read, write) = tokio::io::split(plugin_io);
            let mut peer = Peer::from_io(read, write);
            let sink = CommitSink::new(peer.client(), "fixture-credential");
            if !acknowledge {
                sink.retain_task(batch.clone(), &retained).await.unwrap();
            }
            let pending = retained.pending().await.unwrap();
            assert_eq!(pending.len(), 1);
            let (frame, frozen_digest, journal::Batch::Task(original), _) =
                pending.into_iter().next().unwrap()
            else {
                panic!("expected the retained Task frame");
            };
            assert_eq!(frozen_digest, digest);
            assert_eq!(
                batch_params(&original).unwrap(),
                batch_params(&batch).unwrap()
            );
            assert_eq!(*frame_id.get_or_insert(frame), frame);

            let reader = tokio::spawn(async move { peer.next_request().await });
            let host = tokio::spawn(async move {
                let mut io = BufReader::new(host_io);
                let mut line = String::new();
                io.read_line(&mut line).await.unwrap();
                let request: RpcRequest = serde_json::from_str(&line).unwrap();
                assert_eq!(request.method, "events.put");
                let mut payload = request.params;
                assert_eq!(
                    payload
                        .as_object_mut()
                        .unwrap()
                        .remove("credential")
                        .unwrap(),
                    "fixture-credential"
                );
                assert_eq!(journal::digest(&payload).unwrap(), digest);
                if acknowledge {
                    let receipt = json!({
                        "first_seq": 41, "last_seq": 41,
                        "cursor": "fixture-cursor", "batch_digest": digest,
                    });
                    let response =
                        serde_json::to_string(&RpcResponse::success(request.id, receipt)).unwrap();
                    io.get_mut()
                        .write_all(format!("{response}\n").as_bytes())
                        .await
                        .unwrap();
                }
                // Dropping the first connection after receipt of the request
                // loses precisely that reply, not the source frame on disk.
                payload
            });
            let outcome = sink
                .publish_retained_task(
                    original,
                    frame,
                    digest,
                    &retained,
                    Instant::now() + Duration::from_secs(5),
                )
                .await;
            let payload = host.await.unwrap();
            reader.await.unwrap();
            if acknowledge {
                assert_eq!(wire_id.take(), Some(payload));
                let ack = outcome.unwrap();
                assert_eq!((ack.first_seq, ack.last_seq), (41, 41));
                assert!(retained.pending().await.unwrap().is_empty());
            } else {
                assert!(
                    outcome.is_err(),
                    "a missing reply must not acknowledge a frame"
                );
                assert_eq!(retained.pending().await.unwrap().len(), 1);
                wire_id = Some(payload);
                drop(retained);
                retained = journal::Journal::open(path.0.clone(), binding.clone(), false)
                    .await
                    .unwrap()
                    .unwrap();
            }
        }
    }

    #[derive(Clone, Copy)]
    enum Receipt {
        Exact,
        WrongPermission,
        WrongWake,
    }

    async fn check_receipt(kind: Receipt) {
        let scope = ExecutionScope::AgentGeneration {
            agent_id: "a1".to_owned(),
            generation: 1,
        };
        let binding = journal::Binding {
            scope,
            start_op_id: ulid::Ulid::generate().to_string(),
            start_rev: None,
        };
        let path = JournalFile(binding.path(&std::env::temp_dir()).unwrap());
        let durable = journal::Journal::open(path.0.clone(), binding, true)
            .await
            .unwrap()
            .unwrap();
        let (plugin_io, host_io) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(plugin_io);
        let mut peer = Peer::from_io(read, write);
        let client = peer.client();
        let (attached, subscription) = watch::channel(Some(client.clone()));
        let mut sink = CommitSink::new(client, "fixture-credential");
        sink.bind_agent_journal(durable.clone(), subscription, SecretPolicy::default());
        let (event_kind, data) = if matches!(kind, Receipt::WrongWake) {
            (
                "turn.started",
                json!({"turn_id":"t1","native_trigger":"fixture","command_id":null}),
            )
        } else {
            ("request.opened", json!({"turn_id":"t1","request_id":"r1"}))
        };
        let batch = SourceBatch {
            batch_id: ulid::Ulid::generate().to_string(),
            agent_id: "a1".to_owned(),
            generation: 1,
            source: "stream".to_owned(),
            events: vec![NativeEvent {
                kind: event_kind.to_owned(),
                native_id: "fixture-native-event".to_owned(),
                data,
                ts: None,
            }],
            cursor: Some("c1".to_owned()),
        };
        let expected_digest = journal::digest(&batch_params(&batch).unwrap()).unwrap();
        let _attached = attached;
        let reader = tokio::spawn(async move { peer.next_request().await });
        let host = tokio::spawn(async move {
            let mut io = BufReader::new(host_io);
            let mut line = String::new();
            io.read_line(&mut line).await.unwrap();
            let request: RpcRequest = serde_json::from_str(&line).unwrap();
            assert_eq!(request.method, "events.put");
            let mut wire = request.params;
            let object = wire.as_object_mut().unwrap();
            assert_eq!(object.remove("credential").unwrap(), "fixture-credential");
            assert!(object.remove("runtime_source_frame").unwrap().is_u64());
            assert_eq!(journal::digest(&wire).unwrap(), expected_digest);
            let mut ack =
                json!({"first_seq":41,"last_seq":41,"cursor":"c1","batch_digest":expected_digest});
            match kind {
                Receipt::Exact => {
                    ack["permission_refusal"] = json!({
                        "agent_id":"a1","generation":1,"request_id":"r1","turn_id":"t1",
                        "message":"fixture policy"
                    });
                }
                Receipt::WrongPermission => {
                    ack["permission_refusal"] = json!({
                        "agent_id":"a1","generation":2,"request_id":"r1","turn_id":"t1",
                        "message":"fixture policy"
                    });
                }
                Receipt::WrongWake => {
                    ack["native_wake_cancel"] =
                        json!({"turn_id":"another-turn","reason":"fixture","message":"fixture"});
                }
            }
            io.get_mut()
                .write_all(
                    format!(
                        "{}\n",
                        serde_json::to_string(&RpcResponse::success(request.id, ack)).unwrap()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(8),
            sink.commit(batch, Instant::now() + std::time::Duration::from_secs(5)),
        )
        .await
        .expect("receipt fixture must not block");
        host.await.unwrap();
        reader.abort();
        let pending = durable.pending().await.unwrap();
        match kind {
            Receipt::Exact => {
                assert_eq!(outcome.unwrap().last_seq, 41);
                assert!(pending.is_empty());
            }
            _ => {
                let error = outcome.unwrap_err();
                assert_eq!(error.code, ErrorCode::Unknown);
                assert_eq!(
                    &*error.message,
                    "native event acknowledgement binding is invalid"
                );
                assert_eq!(pending.len(), 1);
                assert_eq!(pending[0].1, expected_digest);
            }
        }
    }

    #[tokio::test]
    async fn exact_permission_ack_settles_the_durable_frame() {
        check_receipt(Receipt::Exact).await;
    }

    #[tokio::test]
    async fn foreign_permission_generation_keeps_the_durable_frame() {
        check_receipt(Receipt::WrongPermission).await;
    }

    #[tokio::test]
    async fn foreign_wake_turn_keeps_the_durable_frame() {
        check_receipt(Receipt::WrongWake).await;
    }
}

//! Authenticated client transport and command-result readback.
use crate::data_dir::{DaemonInfo, DataDir};
use crate::diagnostics::{decode_reply_diagnostics, with_connect_hint};
use crate::identity::{ClientIdentity, caller_identity_for_target};
use eliot_core::ErrorCode;
use eliot_core::api::discovery::{Checked, is_mutation_id_method, method as method_metadata};
use eliot_core::api::harness::HARNESS_UI_PROTOCOL_VERSION;
use eliot_core::api::{
    CommandGetRequest, HarnessListRequest, HarnessListResponse, MAX_SWARM_WAIT_MS,
    SwarmWaitRequest, SwarmWaitResponse, TaskMutationResponse, TriggerFolderIntakeRequest,
    TriggersDefinition, TriggersEditRequest, TriggersEditResponse, TriggersGetRequest,
    TriggersGetResponse, WaitEntryResult, WaitTurnRef,
};
use eliot_core::rpc::{DAEMON_RPC_INTENT_FIELD, RpcError, RpcIntent, RpcRequest, RpcResponse};
use eliot_core::{
    Command, CommandState, Error, MAX_STDERR_DIAGNOSTIC_BYTES, Result, SecretPolicy,
    bound_stderr_diagnostics,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    future::Future,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep_until, timeout_at};
use tokio_util::codec::{Framed, LinesCodec};
use ulid::Ulid;

pub const MAX_RPC_FRAME_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(35);

#[derive(Clone, Debug, PartialEq, Eq)]
struct HarnessUiCacheKey {
    data_dir: PathBuf,
    boot_id: String,
    pid: u32,
    process_birth: String,
    protocol_version: u32,
}

struct CachedHarnessUi {
    key: HarnessUiCacheKey,
    response: Arc<HarnessListResponse>,
}

static HARNESS_UI_CACHE: Mutex<Option<CachedHarnessUi>> = Mutex::const_new(None);

/// Nonsemantic IPC timings. Handler time includes authentication, lock waits and
/// Store work; the remaining round trip includes framing/serialization and I/O.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CallTimings {
    pub connect_ns: u64,
    pub round_trip_ns: u64,
    pub decode_ns: u64,
    pub handle_ns: Option<u64>,
}

pub struct AgentMcpToolCall<'a> {
    pub id: &'a str,
    pub read_only: bool,
}

/// Measure the same authenticated client path, with no retry after uncertain
/// delivery. Timings are diagnostic metadata, never part of a durable result.
pub async fn client_call_measured(
    path: &Path,
    method: &str,
    params: Value,
) -> Result<(Value, CallTimings)> {
    validate_client_call(method, &params)?;
    let identity = caller_identity_for_target(path)?;
    let mut timings = CallTimings::default();
    let value = client_call_with_identity_measured(
        path,
        method,
        params,
        identity,
        Some(&mut timings),
        None,
        false,
    )
    .await?;
    Ok((value, timings))
}
fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

/// Make one authenticated local JSON-RPC call. Clients open only an existing
/// private root; reads never initialize credentials, a database, or a daemon.
pub async fn client_call(path: &Path, method: &str, params: Value) -> Result<Value> {
    validate_client_call(method, &params)?;
    let identity = caller_identity_for_target(path).map_err(before_send)?;
    client_call_with_identity(path, method, params, identity).await
}

/// Carry a read-only MCP invocation to the live Router while keeping the
/// ordinary inherited CLI authority.
pub async fn client_call_read_only(path: &Path, method: &str, params: Value) -> Result<Value> {
    validate_client_call(method, &params)?;
    let identity = caller_identity_for_target(path).map_err(before_send)?;
    client_call_with_identity_measured(path, method, params, identity, None, None, true).await
}

/// Require the inherited identity to be a complete Agent identity scoped to
/// `target`. This validates only local role context and never opens the data
/// directory or reads the Owner token; the Router remains authoritative for
/// generation. An Agent identity issued by another data directory is rejected
/// here instead of falling back to Owner authority.
pub fn require_agent_identity(target: &Path) -> Result<()> {
    required_agent_identity_for(target).map(|_| ())
}

/// Make one Agent-authenticated daemon RPC from the shared Swarm MCP tool boundary.
/// The call id is private provenance metadata; RPC params remain unchanged.
pub async fn client_call_with_agent_mcp_tool(
    path: &Path,
    method: &str,
    params: Value,
    call: AgentMcpToolCall<'_>,
) -> Result<Value> {
    validate_client_call(method, &params)?;
    if Ulid::from_string(call.id).is_err() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Swarm MCP call id is invalid",
        ));
    }
    let identity = required_agent_identity_for(path)?;
    client_call_with_identity_measured(
        path,
        method,
        params,
        identity,
        None,
        Some(call.id),
        call.read_only,
    )
    .await
}

/// Agent MCP HTTP request carrying its exact per-request authority. This
/// accepts no Owner fallback and leaves live generation/token verification to
/// the same authenticated local Router path used by Agent stdio calls.
pub async fn client_call_with_explicit_agent_mcp_tool(
    path: &Path,
    method: &str,
    params: Value,
    call: AgentMcpToolCall<'_>,
    agent_id: &str,
    generation: i64,
    token: &str,
) -> Result<Value> {
    validate_client_call(method, &params)?;
    if Ulid::from_string(call.id).is_err() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "invalid Agent MCP request identity",
        ));
    }
    let identity = explicit_agent_identity(agent_id, generation, token)?;
    client_call_with_identity_measured(
        path,
        method,
        params,
        identity,
        None,
        Some(call.id),
        call.read_only,
    )
    .await
}

/// Verify an exact Agent HTTP request credential against the live daemon.
pub async fn verify_explicit_agent_identity(
    path: &Path,
    agent_id: &str,
    generation: i64,
    token: &str,
) -> Result<()> {
    let identity = explicit_agent_identity(agent_id, generation, token)?;
    client_call_with_identity(path, "api.identity", json!({}), identity)
        .await
        .map(|_| ())
}

/// Build the Agent identity carried by one MCP request, rejecting blank or
/// non-positive fields before any daemon contact.
fn explicit_agent_identity(agent_id: &str, generation: i64, token: &str) -> Result<ClientIdentity> {
    if agent_id.trim().is_empty() || generation <= 0 || token.is_empty() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "invalid Agent MCP request identity",
        ));
    }
    Ok(ClientIdentity::Agent {
        id: agent_id.to_owned(),
        generation,
        token: token.to_owned(),
    })
}

fn required_agent_identity_for(target: &Path) -> Result<ClientIdentity> {
    match caller_identity_for_target(target)? {
        identity @ ClientIdentity::Agent { .. } => Ok(identity),
        ClientIdentity::Owner | ClientIdentity::Attempt { .. } => Err(Error::new(
            ErrorCode::NotAllowed,
            "a complete Agent identity is required; Owner and Task Attempt contexts are rejected",
        )),
    }
}

async fn client_call_with_identity(
    path: &Path,
    method: &str,
    params: Value,
    identity: ClientIdentity,
) -> Result<Value> {
    client_call_with_identity_measured(path, method, params, identity, None, None, false).await
}

async fn open_client_daemon_info(path: &Path) -> Result<(DataDir, DaemonInfo)> {
    let data_dir = crate::startup::open_client_data_dir(path)
        .await
        .map_err(|error| with_connect_hint(path, error))?;
    let info = data_dir
        .read_daemon_info()
        .map_err(|error| with_connect_hint(path, error))?
        .ok_or_else(|| {
            with_connect_hint(
                path,
                Error::new(ErrorCode::Unavailable, "daemon is not running"),
            )
        })?;
    Ok((data_dir, info))
}

/// Read the daemon-owned, data-only harness vocabulary through one
/// authenticated snapshot. The cache is intentionally process-local: the
/// daemon identity is part of its key, and an in-flight read is discarded if
/// that identity changes before publication.
pub async fn harness_ui(path: &Path) -> Result<Arc<HarnessListResponse>> {
    harness_ui_snapshot(path, true).await?.ok_or_else(|| {
        Error::new(
            ErrorCode::Unavailable,
            "harness UI projection is unavailable",
        )
    })
}

/// Use only the projection loaded by the desktop, for this exact daemon.
pub async fn cached_harness_ui(path: &Path) -> Result<Option<Arc<HarnessListResponse>>> {
    harness_ui_snapshot(path, false).await
}

async fn harness_ui_snapshot(path: &Path, fetch: bool) -> Result<Option<Arc<HarnessListResponse>>> {
    let identity = caller_identity_for_target(path)?;
    if !matches!(identity, ClientIdentity::Owner) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "harness UI projection requires Owner authority",
        ));
    }
    let mut cache = HARNESS_UI_CACHE.lock().await;
    let (data_dir, info) = open_client_daemon_info(path).await.inspect_err(|_| {
        *cache = None;
    })?;
    let key = harness_ui_cache_key(path, &data_dir, &info).inspect_err(|_| {
        *cache = None;
    })?;
    if let Some(cached) = cache.as_ref()
        && cached.key == key
    {
        return Ok(Some(Arc::clone(&cached.response)));
    }
    // A changed key invalidates the old snapshot before any new read begins.
    *cache = None;
    if !fetch {
        return Ok(None);
    }

    let value = load_harness_ui(path, &data_dir, &info, ClientIdentity::Owner).await?;
    let current_info = data_dir.read_daemon_info()?.ok_or_else(|| {
        Error::new(
            ErrorCode::Unavailable,
            "daemon stopped while reading harness UI projection",
        )
    })?;
    let current_key = harness_ui_cache_key(path, &data_dir, &current_info)?;
    if current_info != info || current_key != key {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "daemon identity changed while reading harness UI projection",
        ));
    }
    *cache = Some(CachedHarnessUi {
        key,
        response: Arc::clone(&value),
    });
    Ok(Some(value))
}

fn harness_ui_cache_key(
    path: &Path,
    data_dir: &DataDir,
    info: &DaemonInfo,
) -> Result<HarnessUiCacheKey> {
    let data_dir = std::fs::canonicalize(data_dir.path()).map_err(|error| {
        with_connect_hint(
            path,
            Error::new(
                ErrorCode::DataDirUnavailable,
                format!("canonicalize private daemon data directory: {error}"),
            ),
        )
    })?;
    Ok(HarnessUiCacheKey {
        data_dir,
        boot_id: info.boot_id.clone(),
        pid: info.pid,
        process_birth: info.process_birth.clone(),
        protocol_version: HARNESS_UI_PROTOCOL_VERSION,
    })
}

async fn load_harness_ui(
    path: &Path,
    data_dir: &DataDir,
    info: &DaemonInfo,
    identity: ClientIdentity,
) -> Result<Arc<HarnessListResponse>> {
    let (auth, policy) = authenticated_parts(data_dir, identity)?;
    let request = HarnessListRequest::default();
    request.validate()?;
    let value = raw_client_call(info, "harness.list", json!({}), auth, &policy, false)
        .await
        .map_err(|error| with_connect_hint(path, error))?;
    let response: HarnessListResponse = decode_client_result("harness.list", Ok(value))?;
    request.validate_response(&response)?;
    Ok(Arc::new(response))
}

fn authenticated_parts(
    data_dir: &DataDir,
    identity: ClientIdentity,
) -> Result<(Value, SecretPolicy)> {
    let auth = match identity {
        ClientIdentity::Owner => {
            let token = data_dir.read_owner_token()?;
            json!({"kind": "owner", "credential": token})
        }
        ClientIdentity::Agent {
            id,
            generation,
            token,
        } => json!({
            "kind": "agent",
            "agent_id": id,
            "generation": generation,
            "credential": token,
        }),
        ClientIdentity::Attempt { token } => json!({
            "kind": "attempt",
            "credential": token,
        }),
    };
    let credential = auth["credential"].as_str().unwrap_or("");
    let policy = SecretPolicy::new([credential]);
    Ok((auth, policy))
}

async fn client_call_with_identity_measured(
    path: &Path,
    method: &str,
    params: Value,
    identity: ClientIdentity,
    timings: Option<&mut CallTimings>,
    swarm_mcp_call_id: Option<&str>,
    read_only: bool,
) -> Result<Value> {
    let (data_dir, info) = open_client_daemon_info(path).await.map_err(before_send)?;
    let (mut auth, policy) = authenticated_parts(&data_dir, identity).map_err(before_send)?;
    if let Some(call_id) = swarm_mcp_call_id {
        auth["swarm_mcp_call_id"] = json!(call_id);
    }
    raw_client_call_measured(&info, method, params, auth, &policy, timings, read_only)
        .await
        .map_err(|error| with_connect_hint(path, error))
}

fn validate_client_call(method: &str, params: &Value) -> Result<()> {
    if method.trim().is_empty() || !params.is_object() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "daemon RPC requires a method and object params",
        ));
    }
    Ok(())
}

/// Make one JSON-RPC call using an explicitly supplied owner credential.
///
/// Discovers the validated daemon endpoint without inspecting ambient role
/// credentials or reading owner.token from disk.
pub async fn client_call_with_owner_credential(
    path: &Path,
    method: &str,
    params: Value,
    owner_credential: &str,
) -> Result<Value> {
    validate_client_call(method, &params)?;
    let (_data_dir, info) = open_client_daemon_info(path).await?;
    let auth = json!({
        "kind": "owner",
        "credential": owner_credential,
    });
    let policy = SecretPolicy::new([owner_credential]);
    raw_client_call(&info, method, params, auth, &policy, false)
        .await
        .map_err(|error| with_connect_hint(path, error))
}

/// HTTP bridge only: signed identity has already been checked at the origin.
/// The supervisor-issued credential admits only the remote transport.
pub async fn client_call_with_remote_context(
    path: &Path,
    credential: &str,
    method: &str,
    params: Value,
    remote: &eliot_core::RemoteCallContext,
    read_only: bool,
) -> Result<Value> {
    remote.validate()?;
    if method.trim().is_empty() || !params.is_object() {
        return Err(Error::new(ErrorCode::Invalid, "invalid remote RPC"));
    }
    let (_data_dir, info) = open_client_daemon_info(path).await?;
    let policy = SecretPolicy::new([
        credential,
        &remote.identity.issuer,
        &remote.identity.audience,
    ]);
    let auth = json!({"kind":"remote_mcp", "credential": credential, "remote_call": remote});
    let result = raw_client_call(&info, method, params, auth, &policy, read_only)
        .await
        .map_err(|error| with_connect_hint(path, error))?;
    let echoed: eliot_core::RemoteCallContext = result
        .get("remote_call")
        .cloned()
        .and_then(|mut echo| eliot_core::api::discovery::decode_reply_payload(&mut echo).ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "daemon omitted verified remote call binding",
            )
        })?;
    if &echoed != remote || result.get("result").is_none() {
        return Err(Error::new(
            ErrorCode::Unknown,
            "daemon remote call binding differs",
        ));
    }
    Ok(result["result"].clone())
}

async fn raw_client_call(
    daemon: &DaemonInfo,
    method: &str,
    params: Value,
    auth: Value,
    policy: &SecretPolicy,
    read_only: bool,
) -> Result<Value> {
    raw_client_call_measured(daemon, method, params, auth, policy, None, read_only).await
}

async fn raw_client_call_measured(
    daemon: &DaemonInfo,
    method: &str,
    params: Value,
    auth: Value,
    policy: &SecretPolicy,
    mut timings: Option<&mut CallTimings>,
    read_only: bool,
) -> Result<Value> {
    use eliot_core::rpc::{
        DAEMON_RPC_PROTOCOL, DAEMON_RPC_PROTOCOL_FIELD, LEGACY_DAEMON_RPC_PROTOCOL,
    };
    let daemon_protocol = daemon.rpc_protocol.unwrap_or(LEGACY_DAEMON_RPC_PROTOCOL);
    if daemon_protocol != DAEMON_RPC_PROTOCOL {
        return Err(before_send(Error::new(
            ErrorCode::Unsupported,
            format!(
                "Daemon RPC protocol {daemon_protocol} (release {}) differs from this CLI's protocol {DAEMON_RPC_PROTOCOL}. Use the CLI from the running daemon's release or start the matching daemon.",
                daemon.diagnostic_version,
            ),
        )));
    }
    let mut envelope = serde_json::Map::new();
    if daemon.supports_rpc_intent {
        let intent = if read_only {
            Some(RpcIntent::Read)
        } else if eliot_core::rpc::requires_explicit_write_intent(method) {
            Some(RpcIntent::Write)
        } else {
            None
        };
        if let Some(intent) = intent {
            envelope.insert(DAEMON_RPC_INTENT_FIELD.to_owned(), json!(intent));
        }
    } else if read_only && !is_read_only(method) {
        return Err(before_send(Error::new(
            ErrorCode::NotAllowed,
            "method is not a read-only Swarm operation",
        )));
    }
    let id = auth
        .get("remote_call")
        .and_then(|remote| remote.get("call_id"))
        .cloned()
        .unwrap_or_else(|| Value::String(Ulid::generate().to_string()));
    envelope.insert("_auth".to_owned(), auth);
    envelope.insert("_payload".to_owned(), params.clone());
    if daemon.rpc_protocol.is_some() {
        envelope.insert(
            DAEMON_RPC_PROTOCOL_FIELD.to_owned(),
            json!(DAEMON_RPC_PROTOCOL),
        );
    }
    if timings.is_some() {
        envelope.insert("_timing".to_owned(), Value::Bool(true));
    }

    let request = RpcRequest {
        jsonrpc: "2.0".to_owned(),
        id: id.clone(),
        method: method.to_owned(),
        params: Value::Object(envelope),
    };
    let frame = serde_json::to_string(&request)
        .map_err(|error| Error::new(ErrorCode::Internal, format!("encode daemon RPC: {error}")))?;
    check_frame_size(&frame)?;

    let timeout = call_timeout(method, &params);
    let deadline = Instant::now() + timeout;
    // Connect first, on its own: the handshake writes no request bytes, so a
    // connect timeout or refusal positively establishes zero bytes written
    // and stays a retryable `unavailable` — nothing was admitted.
    let connect_started = Instant::now();
    let peer_exit = crate::process::wait_for_daemon_exit(daemon);
    tokio::pin!(peer_exit);
    let connect = async {
        timeout_at(deadline, crate::ipc::connect(&daemon.endpoint, deadline))
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unavailable,
                    "daemon IPC connect deadline elapsed before any request was sent",
                )
            })?
    };
    let stream = tokio::select! {
        biased;
        result = connect => result.map_err(before_send)?,
        () = &mut peer_exit => return Err(before_send(Error::new(
            ErrorCode::Unavailable, "daemon process exited before the request was sent",
        ))),
    };
    if let Some(timing) = timings.as_deref_mut() {
        timing.connect_ns = nanos(connect_started.elapsed());
    }
    let mut framed = Framed::new(
        stream,
        LinesCodec::new_with_max_length(MAX_RPC_FRAME_BYTES.saturating_sub(1)),
    );
    let read_only = is_read_only(method);
    // From the first possible write, a disconnected mutation can already be
    // admitted. Fail the transport promptly and leave its outcome unresolved.
    let round_trip_started = Instant::now();
    let exchange = async {
        timeout_at(deadline, framed.send(frame))
            .await
            .map_err(|_| exchange_deadline(read_only))?
            .map_err(|_| ipc_closed(read_only, "daemon IPC write failed"))?;
        timeout_at(deadline, framed.next())
            .await
            .map_err(|_| exchange_deadline(read_only))?
            .ok_or_else(|| ipc_closed(read_only, "daemon IPC closed before replying"))?
            .map_err(|error| match error {
                tokio_util::codec::LinesCodecError::Io(_) => {
                    ipc_closed(read_only, "daemon IPC read failed before replying")
                }
                _ => Error::new(ErrorCode::Unknown, "daemon response frame is invalid"),
            })
    };
    let line = tokio::select! {
        biased;
        result = exchange => result?,
        () = &mut peer_exit => return Err(ipc_closed(read_only, "daemon process exited before replying")),
    };
    if let Some(timing) = timings.as_deref_mut() {
        timing.round_trip_ns = nanos(round_trip_started.elapsed());
    }
    if line.len().saturating_add(1) > MAX_RPC_FRAME_BYTES {
        return Err(Error::new(
            ErrorCode::Unknown,
            "daemon response exceeds the 4 MiB frame limit",
        ));
    }
    let decode_started = Instant::now();
    #[derive(Deserialize)]
    struct TimedResponse {
        #[serde(flatten)]
        response: RpcResponse,
        #[serde(default)]
        _timing: Option<Value>,
    }
    let (response, handle_ns) = if timings.is_some() {
        let decoded: TimedResponse = serde_json::from_str(&line)
            .map_err(|_| Error::new(ErrorCode::Unknown, "daemon response is malformed"))?;
        (
            decoded.response,
            decoded
                ._timing
                .and_then(|timing| timing.get("handle_ns").and_then(Value::as_u64)),
        )
    } else {
        (
            serde_json::from_str::<RpcResponse>(&line)
                .map_err(|_| Error::new(ErrorCode::Unknown, "daemon response is malformed"))?,
            None,
        )
    };
    if let Some(timing) = timings {
        timing.decode_ns = nanos(decode_started.elapsed());
        timing.handle_ns = handle_ns;
    }
    if response.jsonrpc != "2.0" || response.id != id {
        return Err(Error::new(
            ErrorCode::Unknown,
            "daemon response does not match the request",
        ));
    }
    response
        .into_result()
        .map_err(|error| core_error(error, policy))
}

fn ipc_closed(read_only_or_unsent: bool, message: &str) -> Error {
    if read_only_or_unsent {
        Error::new(ErrorCode::Unavailable, message)
    } else {
        Error::new(
            ErrorCode::Unknown,
            format!("{message}; mutation outcome is unknown"),
        )
    }
    .with_where("client.ipc")
}

fn before_send(error: Error) -> Error {
    if error.failure_where.is_some() {
        error
    } else {
        error.with_where("client.rpc.before_send")
    }
}

fn exchange_deadline(read_only: bool) -> Error {
    Error::new(
        ErrorCode::Unknown,
        "daemon RPC exceeded its absolute deadline",
    )
    .with_where(if read_only {
        "client.rpc.read_deadline"
    } else {
        "client.rpc.reply_deadline"
    })
}

/// Typed caller boundary over the existing authenticated client. Params are
/// serialized once; transport/domain errors retain their original diagnostics.
/// Current public RPC results are objects, never positional arrays or scalars;
/// `null` is additionally accepted for reads that retain nothing.
pub async fn client_call_typed<P: Serialize + ?Sized, R: DeserializeOwned>(
    data_dir: &Path,
    method: &str,
    params: &P,
) -> Result<R> {
    let params = serde_json::to_value(params).map_err(|_| request_encoding_error())?;
    decode_client_result(method, client_call(data_dir, method, params).await)
}

fn request_encoding_error() -> Error {
    Error::new(
        ErrorCode::Invalid,
        "daemon RPC parameters could not be serialized",
    )
}

/// Failure phase for a checked call, so callers can retain their diagnostics.
#[derive(Debug)]
pub enum CheckedCallError {
    Call(Error),
    Encode,
    Decode(serde_json::Error),
    Reply(Error),
}

/// Select the caller's existing acceptance rule for the raw reply shape.
pub enum CheckedReplyShape {
    Typed,
    ObjectOrNull,
}

/// Check the request, call its registered method, and check the decoded reply.
pub async fn client_call_checked<R: eliot_core::api::Checked>(
    data_dir: &Path,
    request: &R,
    shape: CheckedReplyShape,
) -> std::result::Result<R::Reply, CheckedCallError> {
    request.check().map_err(CheckedCallError::Call)?;
    let params = serde_json::to_value(request).map_err(|_| CheckedCallError::Encode)?;
    let mut raw = client_call(data_dir, R::METHOD, params)
        .await
        .map_err(CheckedCallError::Call)?;
    let mut reply =
        decode_reply_in_shape(R::METHOD, &mut raw, shape).map_err(CheckedCallError::Decode)?;
    request.sanitize_reply(&mut reply);
    request
        .check_reply(&reply)
        .map_err(CheckedCallError::Reply)?;
    Ok(reply)
}

async fn checked_typed_call<R: eliot_core::api::Checked>(
    data_dir: &Path,
    request: &R,
) -> Result<R::Reply> {
    client_call_checked(data_dir, request, CheckedReplyShape::ObjectOrNull)
        .await
        .map_err(|error| match error {
            CheckedCallError::Call(error) | CheckedCallError::Reply(error) => error,
            CheckedCallError::Encode => request_encoding_error(),
            CheckedCallError::Decode(_) => unreadable_daemon_result(R::METHOD),
        })
}

/// Resolve current extension authorization using the original caller's identity.
pub async fn extension_launch_profile(
    data_dir: &Path,
    name: String,
) -> Result<eliot_core::api::ProcessProfile> {
    use eliot_core::api::{
        ConfigExtensionRequest, ConfigExtensionResponse, ConfigGetRequest, ConfigGetResponse,
    };
    if !crate::client_is_owner(data_dir)? {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "extension launch requires the local owner",
        ));
    }
    let accepted: ConfigGetResponse =
        client_call_typed(data_dir, "config.get", &ConfigGetRequest {}).await?;
    let request = ConfigExtensionRequest {
        name,
        expected_rev: accepted.config_rev,
    };
    request.validate()?;
    let projection: ConfigExtensionResponse =
        client_call_typed(data_dir, "config.extension", &request).await?;
    if projection.name != request.name
        || projection.config_rev != request.expected_rev
        || accepted.definition.extensions.get(&request.name) != Some(&projection.profile_id)
        || accepted
            .definition
            .process_profiles
            .get(&projection.profile_id)
            != Some(&projection.profile)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "extension projection does not match the accepted revision",
        ));
    }
    projection.profile.validate_foreground()?;
    Ok(projection.profile)
}

/// Read the accepted trigger definition and its durable scheduler checkpoints.
pub async fn get_triggers(data_dir: &Path) -> Result<TriggersGetResponse> {
    checked_typed_call(data_dir, &TriggersGetRequest {}).await
}

/// Admit a complete trigger definition against its expected configuration revision.
pub async fn edit_triggers(
    data_dir: &Path,
    mutation_id: String,
    expected_rev: i64,
    definition: TriggersDefinition,
) -> Result<TriggersEditResponse> {
    let request = TriggersEditRequest {
        id: mutation_id,
        expected_rev,
        definition,
    };
    client_call_checked(data_dir, &request, CheckedReplyShape::ObjectOrNull)
        .await
        .map_err(|error| match error {
            CheckedCallError::Call(error)
                if !matches!(error.code, ErrorCode::Internal | ErrorCode::InvalidResponse) =>
            {
                error
            }
            CheckedCallError::Encode => request_encoding_error(),
            // An internal/untyped error or a malformed receipt can follow commit.
            _ => unreadable_daemon_result(TriggersEditRequest::METHOD),
        })
}

/// Admit one folder brief through the accepted trigger and return its Task receipt.
pub async fn folder_intake(
    data_dir: &Path,
    mutation_id: String,
    trigger_id: String,
    expected_rev: i64,
    include: Option<String>,
) -> Result<TaskMutationResponse> {
    let request = TriggerFolderIntakeRequest {
        id: mutation_id,
        trigger_id,
        expected_rev,
        include,
    };
    checked_typed_call(data_dir, &request).await
}

const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// A read-only RPC may use only the remainder of the observation deadline.
pub async fn wait_read<T>(
    deadline: Instant,
    call: impl Future<Output = Result<T>>,
) -> Result<Option<T>> {
    if Instant::now() >= deadline {
        return Ok(None);
    }
    match timeout_at(deadline, call).await {
        Ok(reply) if Instant::now() < deadline => reply.map(Some),
        _ => Ok(None),
    }
}

/// A whole snapshot loop uses the same absolute deadline as its caller.
pub async fn wait_slices<T, F: Future<Output = Result<T>>, E>(
    deadline: Instant,
    mut poll: impl FnMut(u64) -> F,
    mut settled: impl FnMut(&T) -> std::result::Result<bool, E>,
    mut read_error: impl FnMut(Error) -> E,
) -> std::result::Result<Option<T>, E> {
    let mut last = None;
    loop {
        let started = Instant::now();
        let remaining = deadline.saturating_duration_since(started);
        if remaining.is_zero() {
            return Ok(last);
        }
        // Reserve some of the final slice for the response and exact readback.
        let wait_ms = remaining
            .saturating_sub(WAIT_POLL_INTERVAL)
            .as_millis()
            .min(u128::from(MAX_SWARM_WAIT_MS)) as u64;
        let reply = match wait_read(deadline, poll(wait_ms)).await {
            Ok(Some(reply)) => reply,
            Ok(None) => return Ok(last),
            Err(error) if retryable_wait_read(&error) => {
                wait_pause(deadline).await;
                continue;
            }
            Err(error) => return Err(read_error(error)),
        };
        if settled(&reply)? {
            return Ok(Some(reply));
        }
        last = Some(reply);
        if wait_ms == 0 {
            // One final snapshot in the reserve is enough. A completed one
            // already returned above and can spend the reserve on exact readback.
            sleep_until(deadline).await;
            return Ok(last);
        }
        if started.elapsed() < Duration::from_millis(wait_ms) {
            sleep_until((Instant::now() + Duration::from_millis(25)).min(deadline)).await;
        }
    }
}

pub fn retryable_wait_read(error: &Error) -> bool {
    matches!(error.code.as_str(), "unavailable" | "busy")
        || error.failure_where.as_deref() == Some("client.rpc.read_deadline")
}

pub async fn wait_pause(deadline: Instant) {
    sleep_until((Instant::now() + WAIT_POLL_INTERVAL + wait_retry_jitter()).min(deadline)).await;
}

pub fn wait_retry_jitter() -> Duration {
    Duration::from_millis(Ulid::generate().random() as u64 % 50)
}

pub fn wait_turn_binding(entry: &WaitEntryResult) -> Option<WaitTurnRef> {
    Some(WaitTurnRef::new(
        entry.agent.as_ref()?,
        entry.generation?,
        entry.turn_id.as_ref()?,
    ))
}

fn wait_binding_mismatch() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "read response does not match the requested binding",
    )
    .with_where("client.wait.binding")
}

pub fn check_wait_command_binding(
    binding: &mut Option<WaitTurnRef>,
    entry: &WaitEntryResult,
) -> Result<()> {
    if let Some(observed) = wait_turn_binding(entry) {
        if binding.get_or_insert_with(|| observed.clone()) != &observed {
            return Err(wait_binding_mismatch());
        }
    } else if binding.is_some()
        && !matches!(
            entry.status.as_str(),
            "unknown" | "not_found" | "not_visible"
        )
    {
        return Err(wait_binding_mismatch());
    }
    Ok(())
}

/// Latest verified evidence, not an inferred outcome.
pub enum CommandWaitObservation {
    Snapshot(String),
    Exact(CommandState),
}

/// Read-only observation of one original admitted command across local slices.
pub struct CommandWait {
    query: CommandGetRequest,
    binding: Option<WaitTurnRef>,
    readback: bool,
    last: Option<CommandWaitObservation>,
}

impl CommandWait {
    pub fn new(id: &str) -> Result<Self> {
        let query = CommandGetRequest::new(id);
        query.validate()?;
        Ok(Self {
            query,
            binding: None,
            readback: false,
            last: None,
        })
    }

    pub fn last(&self) -> Option<&CommandWaitObservation> {
        self.last.as_ref()
    }

    pub fn awaiting_exact(&self) -> bool {
        self.readback
    }

    /// The exact command row decides settlement, not the bound turn waking
    /// swarm.wait. A later slice retains its binding and verified evidence.
    pub async fn read<S, SF, C, CF>(
        &mut self,
        deadline: Instant,
        mut snapshot: S,
        mut readback: C,
        mut observe: impl FnMut(&CommandWaitObservation),
    ) -> Result<Option<Command>>
    where
        S: FnMut(SwarmWaitRequest) -> SF,
        SF: Future<Output = Result<SwarmWaitResponse>>,
        C: FnMut(CommandGetRequest) -> CF,
        CF: Future<Output = Result<Command>>,
    {
        if !self.readback {
            let request = SwarmWaitRequest::new(vec![self.query.id.clone()], Vec::new(), "all", 0);
            let reply = wait_slices(
                deadline,
                |wait_ms| {
                    let mut request = request.clone();
                    request.wait_ms = wait_ms;
                    snapshot(request)
                },
                |reply| {
                    request.validate_response(reply)?;
                    let entry = &reply.results[0];
                    check_wait_command_binding(&mut self.binding, entry)?;
                    if !matches!(entry.status.as_str(), "not_found" | "not_visible") {
                        let observed = CommandWaitObservation::Snapshot(entry.status.clone());
                        observe(&observed);
                        self.last = Some(observed);
                    }
                    Ok(reply.completed)
                },
                |error| error,
            )
            .await?;
            self.readback = reply.is_some_and(|reply| reply.completed);
        }
        while self.readback && Instant::now() < deadline {
            let command = match wait_read(deadline, readback(self.query.clone())).await {
                Ok(Some(command)) => command,
                Ok(None) => break,
                Err(error) if retryable_wait_read(&error) => {
                    wait_pause(deadline).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            self.query.validate_response(&command)?;
            if let Some(bound) = &self.binding
                && (command.target.as_deref() != Some(bound.agent.as_str())
                    || command.generation != Some(bound.generation)
                    || (command.state != CommandState::Unknown
                        && command.turn_id.as_deref() != Some(bound.turn_id.as_str())))
            {
                return Err(wait_binding_mismatch());
            }
            if self.binding.is_none()
                && let (Some(agent), Some(generation), Some(turn)) =
                    (&command.target, command.generation, &command.turn_id)
            {
                self.binding = Some(WaitTurnRef::new(agent, generation, turn));
            }
            let observed = CommandWaitObservation::Exact(command.state);
            observe(&observed);
            self.last = Some(observed);
            if command.state.is_terminal() || command.state == CommandState::Unknown {
                return Ok(Some(command));
            }
            wait_pause(deadline).await;
        }
        Ok(None)
    }
}

pub async fn wait_command(
    data_dir: &Path,
    wait: &mut CommandWait,
    deadline: Instant,
) -> Result<Option<Command>> {
    wait.read(
        deadline,
        |request| async move { client_call_typed(data_dir, "swarm.wait", &request).await },
        |request| async move { client_call_typed(data_dir, "command.get", &request).await },
        |_| {},
    )
    .await
}

fn decode_client_result<R: DeserializeOwned>(method: &str, result: Result<Value>) -> Result<R> {
    let mut result = result?;
    decode_reply_in_shape(method, &mut result, CheckedReplyShape::ObjectOrNull)
        .map_err(|_| unreadable_daemon_result(method))
}

fn decode_reply_in_shape<R: DeserializeOwned>(
    method: &str,
    raw: &mut Value,
    shape: CheckedReplyShape,
) -> serde_json::Result<R> {
    if matches!(shape, CheckedReplyShape::ObjectOrNull) && !raw.is_object() && !raw.is_null() {
        return Err(serde::de::Error::custom("expected an object or null"));
    }
    eliot_core::api::discovery::decode_reply(method, raw)
}

/// A reply arrived, but its shape cannot confirm the result for this client.
pub fn unreadable_daemon_result(method: &str) -> Error {
    let mut message = format!(
        "The daemon replied to {method} with a result this CLI cannot read. Use the CLI from the running daemon's release."
    );
    if is_mutation_id_method(method) {
        message.push_str(" Read back the original mutation ID before retrying.");
    } else if !is_read_only(method) {
        message.push_str(" Verify the operation's outcome before retrying.");
    }
    Error::new(ErrorCode::Unknown, message).with_where("client.rpc.decode_result")
}

fn core_error(error: RpcError, policy: &SecretPolicy) -> Error {
    let mut data = error.data.unwrap_or_else(|| json!({}));
    let code = match data.get("code") {
        None => ErrorCode::Internal,
        Some(value) => match value.as_str().and_then(ErrorCode::decode_wire) {
            Some(code) => code,
            None => {
                return Error::new(ErrorCode::InvalidResponse, "invalid daemon RPC error code")
                    .with_received_rpc_code(error.code);
            }
        },
    };
    let message = policy.redact_text(&error.message);
    for field in ["field", "expected"] {
        if let Some(Value::String(value)) = data.get_mut("details").and_then(|d| d.get_mut(field)) {
            *value = policy.redact_text(value);
        }
    }
    let Some(object) = data.as_object_mut() else {
        return Error::new(code, message).with_received_rpc_code(error.code);
    };
    let diagnostics = object
        .remove("diagnostics")
        .and_then(|mut value| {
            value
                .as_array_mut()
                .map(|entries| decode_reply_diagnostics(entries, policy))
        })
        .unwrap_or_default();
    object.insert("code".to_owned(), json!(code));
    object.insert("message".to_owned(), json!(message));
    let mut result: Error = eliot_core::api::discovery::decode_reply_payload(&mut data)
        .unwrap_or_else(|_| Error::new(code, message));
    *result.diagnostics = diagnostics;
    bound_stderr_diagnostics(&mut result.diagnostics, MAX_STDERR_DIAGNOSTIC_BYTES);
    result.with_received_rpc_code(error.code)
}

fn call_timeout(method: &str, params: &Value) -> Duration {
    if method == "daemon.shutdown" && params.get("backup") != Some(&Value::Bool(true)) {
        // A shutdown without backup replies promptly; only the backup
        // path waits out the full metadata budget below.
        DEFAULT_CALL_TIMEOUT
    } else if method == "events.subscribe" {
        let wait_ms = params
            .get("wait_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            .min(30_000);
        // One long-poll legitimately spans the server wait window plus store
        // contention under sustained multi-hundred-events/s load. Bound the
        // processing/connect slack by the standard RPC timeout instead of a
        // fixed few seconds, so a transient stall delays one page instead of
        // killing the stream with an absolute deadline.
        Duration::from_millis(wait_ms).saturating_add(DEFAULT_CALL_TIMEOUT)
    } else {
        // Every other method waits out its METHODS budget plus the
        // historical IPC slack, so the client never cuts a reply the
        // server legitimately takes longer to produce. Unknown methods
        // keep the standard timeout.
        method_metadata(method).map_or(DEFAULT_CALL_TIMEOUT, |entry| {
            Duration::from_secs(entry.deadline_s).saturating_add(Duration::from_secs(5))
        })
    }
}

fn check_frame_size(frame: &str) -> Result<()> {
    if frame.len().saturating_add(1) > MAX_RPC_FRAME_BYTES {
        Err(Error::new(
            ErrorCode::FrameTooLarge,
            "daemon RPC frame exceeds 4 MiB",
        ))
    } else {
        Ok(())
    }
}

pub use eliot_core::api::discovery::is_read_only;

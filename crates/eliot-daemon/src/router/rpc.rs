use super::*;
use eliot_core::api::UpdateHealthRequest;
use eliot_core::api::discovery::MethodHandler;
use serde::Deserialize;

/// Build an error from a code read back from retained or peer supplied data.
/// Unknown bounded codes remain forward compatible; an overlong value is a
/// protocol error and is never truncated into a recognized code.
pub(super) fn error_from_wire_code(code: &str, message: &str) -> Error {
    match ErrorCode::decode_wire(code) {
        Some(code) => Error::new(code, message),
        None => Error::new(
            ErrorCode::InvalidReply,
            "error code exceeds supported length",
        ),
    }
}

pub(super) struct OwnerSubmissionQueue {
    slots: Semaphore,
    pending: Mutex<VecDeque<PendingOwnerSubmission>>,
    flush: AsyncMutex<()>,
}

impl Default for OwnerSubmissionQueue {
    fn default() -> Self {
        Self {
            slots: Semaphore::new(eliot_store::MAX_OWNER_SUBMISSION_GROUP * 2),
            pending: Mutex::default(),
            flush: AsyncMutex::default(),
        }
    }
}

struct PendingOwnerSubmission {
    input: (String, Option<String>, OwnerProcess),
    reply: oneshot::Sender<(Result<()>, std::time::Instant)>,
}

#[derive(Clone)]
pub(super) enum Principal {
    Owner,
    /// The Owner's current Grant and the verified Access call it admits.
    RemoteAccess(
        eliot_core::RemoteAccessGrant,
        Box<eliot_core::RemoteCallContext>,
    ),
    Swarm(&'static str),
    MemoryInference {
        client_id: String,
        token_version: i64,
    },
    Agent {
        id: String,
        generation: i64,
    },
    Attempt(eliot_core::CommandScope, String),
}

/// A request retains its original JSON until the handler's existing validation
/// gate decodes the registry's request type.
pub(super) struct RpcParams<'a, T> {
    value: &'a Value,
    request: std::marker::PhantomData<fn() -> T>,
}

impl<'a, T> RpcParams<'a, T> {
    pub(super) fn new(value: &'a Value) -> Self {
        Self {
            value,
            request: std::marker::PhantomData,
        }
    }

    pub(super) fn as_value(&self) -> &'a Value {
        self.value
    }

    pub(super) fn decode_with(&self, decode: impl FnOnce(&Value) -> Result<T>) -> Result<T> {
        decode(self.value)
    }

    pub(super) fn decode(&self) -> Result<T>
    where
        T: serde::de::DeserializeOwned + schemars::JsonSchema,
    {
        eliot_core::api::discovery::decode_params(self.value.clone())
    }
}

/// A handler can keep its serialization errors and wire redaction at the
/// original boundary while the dispatcher checks which response it encodes.
pub(super) struct RpcReply<T> {
    value: Value,
    response: std::marker::PhantomData<fn() -> T>,
}

impl<T> RpcReply<T> {
    pub(super) fn encode(value: T) -> serde_json::Result<Self>
    where
        T: serde::Serialize,
    {
        serde_json::to_value(value).map(|value| Self {
            value,
            response: std::marker::PhantomData,
        })
    }

    pub(super) fn encode_internal(value: T, message: &'static str) -> Result<Self>
    where
        T: serde::Serialize,
    {
        Self::encode(value).map_err(|_| Error::new(ErrorCode::Internal, message))
    }

    pub(super) fn from_stored(value: Value) -> Result<Self>
    where
        T: serde::de::DeserializeOwned,
    {
        T::deserialize(&value).map_err(|_| {
            Error::new(ErrorCode::SourceIntegrity, "stored RPC response is invalid")
        })?;
        Ok(Self {
            value,
            response: std::marker::PhantomData,
        })
    }

    pub(super) fn as_value(&self) -> &Value {
        &self.value
    }

    pub(super) fn as_value_mut(&mut self) -> &mut Value {
        &mut self.value
    }

    pub(super) fn into_value(self) -> Value {
        self.value
    }
}

macro_rules! rpc_argument {
    (request, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $request
    };
    (principal, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $principal
    };
    (context, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $context
    };
    (owner_process, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $context.owner_process
    };
    (name, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        $name
    };
    (aged, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        true
    };
    (current, $request:ident, $principal:ident, $context:ident, $name:expr) => {
        false
    };
}

macro_rules! await_rpc {
    (direct, $call:expr) => {
        $call.await
    };
    (boxed, $call:expr) => {
        Box::pin($call).await
    };
}

macro_rules! dispatch_rpc {
    ($router:ident, $binding:ident, $params:ident, $principal:ident, $context:ident,
        $($(#[$attr:meta])* $variant:ident: $name:literal, $request:ty => $response:ty,
            $mutates:literal, [$($allowed:ident),+], $remote:literal, $deadline:literal,
            $style:ident $handler:ident($($argument:ident),*),
            $($checked:ident,)?
            $summary:literal, $example:tt;)*) => {{
        match $binding {
            $($(#[$attr])* MethodHandler::$variant => Box::pin(async move {
                let request = RpcParams::<$request>::new($params);
                let response: Result<RpcReply<$response>> = await_rpc!(
                    $style,
                    $router.$handler($(rpc_argument!($argument, request, $principal, $context, $name)),*)
                );
                response.map(RpcReply::into_value)
            }),)*
        }
    }};
}

pub(super) enum DispatchTarget<'a> {
    Registered(MethodHandler),
    InboxLogin,
    InboxSubmit,
    InboxTaskGoal(&'a eliot_core::api::OwnerAction),
    InboxVerifyWorkCommit,
}

impl Router {
    async fn handle(
        &self,
        method: &str,
        mut wire_params: Value,
        peer: Option<crate::platform::custody::LocalPeer>,
        log_principal: &mut String,
    ) -> Result<Value> {
        let remote = wire_params
            .get("_auth")
            .and_then(|a| a.get("remote_call"))
            .cloned();
        let mcp_call_id = wire_params
            .get_mut("_auth")
            .and_then(Value::as_object_mut)
            .and_then(|auth| auth.remove("swarm_mcp_call_id"));
        let intent = wire_params
            .as_object_mut()
            .and_then(|envelope| envelope.remove(eliot_core::rpc::DAEMON_RPC_INTENT_FIELD));
        let (principal, params, owner_peer) = self.authenticate(method, wire_params, peer).await?;
        *log_principal = diagnostic_principal(&principal);
        auth_login::authorize_local(method, &principal, owner_peer.as_ref(), remote.is_some())?;
        validate_rpc_intent(method, intent)?;
        // The mixed update method also runs adapter probes. Its in-memory
        // snapshots submit nothing and must not queue an audit write behind
        // the recovery work they observe. Keep the method's admission fence.
        let update_snapshot = method == "daemon.update.health"
            && matches!(
                UpdateHealthRequest::deserialize(&params),
                Ok(UpdateHealthRequest::ReadinessV1 | UpdateHealthRequest::Boot)
            );
        let owner_process = (matches!(principal, Principal::Owner)
            && registered_method(method).is_some_and(|method| method.mutates)
            && !update_snapshot)
            .then(|| self.owner_process(owner_peer.as_ref()));
        let remote: Option<eliot_core::RemoteCallContext> = remote
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "invalid remote context"))?;
        let mcp_trace = if let Some(call_id) = mcp_call_id.as_ref() {
            let call_id = call_id
                .as_str()
                .filter(|id| ulid::Ulid::from_string(id).is_ok())
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "Swarm MCP call id is invalid"))?;
            self.begin_swarm_mcp_tool_call(&principal, remote.as_ref(), call_id, method)
                .await
        } else {
            None
        };
        let context = SubmissionContext {
            remote: remote.as_ref(),
            owner_process: owner_process.as_ref(),
            owner_automation: false,
            direct_command_rpc: method == "command.submit",
            ..SubmissionContext::default()
        };
        let result = self
            .handle_authorized(method, params, principal, context)
            .await;
        if let Some(trace) = mcp_trace {
            self.finish_swarm_mcp_tool_call(&trace, result.is_err())
                .await;
        }
        let result = result?;
        Ok(match remote {
            Some(remote) => json!({"result": result, "remote_call": remote}),
            None => result,
        })
    }

    fn owner_process(&self, peer: Option<&crate::platform::custody::LocalPeer>) -> OwnerProcess {
        #[cfg(any(windows, target_os = "linux"))]
        let (pid, image_path) = (
            peer.map(|peer| peer.process_id()),
            peer.and_then(|peer| peer.image_path()).map(|path| {
                const MAX_IMAGE_PATH_BYTES: usize = 4096;
                const TRUNCATED: &str = " [truncated]";
                let mut path = self.secret_policy_snapshot().redact_text(&path);
                if path.len() > MAX_IMAGE_PATH_BYTES {
                    path.truncate(path.floor_char_boundary(MAX_IMAGE_PATH_BYTES - TRUNCATED.len()));
                    path.push_str(TRUNCATED);
                }
                path
            }),
        );
        #[cfg(not(any(windows, target_os = "linux")))]
        let (pid, image_path) = {
            let _ = peer;
            (None, None)
        };
        OwnerProcess { pid, image_path }
    }

    #[cfg(debug_assertions)]
    async fn panic_test(
        &self,
        params: RpcParams<'_, eliot_core::api::DaemonPanicTestRequest>,
    ) -> Result<RpcReply<eliot_core::api::DaemonPanicTestResponse>> {
        params.decode()?.validate()?;
        // IPC triggers the panic after sending this acknowledgement.
        RpcReply::encode_internal(
            eliot_core::api::DaemonPanicTestResponse {
                state: "panicking".to_owned(),
            },
            "panic acknowledgement could not be encoded",
        )
    }

    async fn rpc_agent_archive(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentArchiveRequest>,
    ) -> Result<RpcReply<eliot_core::api::AgentTreeResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let mut store = self.inner.store.lock().await;
        let change =
            store.archive_agent_tree(&request.id, &request.agent, request.archived, now_ms())?;
        self.publish_locked(&change.events);
        RpcReply::encode_internal(change.value, "Agent tree result encoding failed")
    }

    // Select the handler before polling. An async match keeps a large debug
    // poll frame live twice when owner.decide dispatches its bound action.
    pub(super) fn dispatch<'a>(
        &'a self,
        target: DispatchTarget<'a>,
        params: &'a Value,
        principal: &'a Principal,
        context: SubmissionContext<'a>,
    ) -> futures_util::future::BoxFuture<'a, Result<Value>> {
        // Bound choices can have narrower inputs or authority than a public RPC.
        // Only the Inbox can select these entry points.
        match target {
            DispatchTarget::Registered(binding) => {
                eliot_core::swarm_methods!(dispatch_rpc, self, binding, params, principal, context)
            }
            DispatchTarget::InboxLogin => Box::pin(self.inbox_login(params, context)),
            DispatchTarget::InboxSubmit => Box::pin(self.submit_bound(params, principal, context)),
            DispatchTarget::InboxTaskGoal(action) => {
                Box::pin(self.edit_task_goal(action, principal))
            }
            DispatchTarget::InboxVerifyWorkCommit => Box::pin(self.verify_work_commit(params)),
        }
    }

    async fn handle_authorized(
        &self,
        method: &str,
        params: Value,
        principal: Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        let operation = registered_method(method);
        authorize_rpc_method(&principal, method, operation)?;
        if let Principal::RemoteAccess(grant, _) = &principal {
            self.authorize_remote_scope(grant, method, &params).await?;
        }
        let operation =
            operation.ok_or_else(|| discovery::unavailable_method(method, &principal))?;
        let _write = if method != "daemon.shutdown" && operation.mutates {
            let guard = self.inner.restart_writes.read().await;
            if self.is_restart_requested() {
                if matches!(method, "launch.enqueue" | "project.assignment.launch")
                    || (method == "child.run" && params.get("text").is_some())
                    || (method == "command.submit" && params["verb"] == "launch")
                {
                    return Err(update_launch_refusal());
                }
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "the Store is sealed for replacement",
                ));
            }
            // Command submission performs its verb-level check under the
            // Store writer. Other mutations must not enter behind the fence.
            if self.lossless_quiescing() && method != "command.submit" {
                return Err(Error::new(
                    ErrorCode::DaemonUpdateInProgress,
                    "daemon is waiting for admitted work to finish before update",
                ));
            }
            Some(guard)
        } else {
            None
        };
        // var.set carries its audit in the var worker's group commit, so it
        // crosses one queue instead of two. Attempts refused before the
        // worker audit through the FIFO from the var.set handler.
        if method != "var.set"
            && let Some(process) = context.owner_process
        {
            let mutation_id = params
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| ulid::Ulid::from_string(id).is_ok());
            let batched = method == "command.submit"
                && params["verb"].as_str().is_some_and(is_user_event_verb);
            let result = if batched {
                self.record_ready_owner_submission(method, mutation_id, process)
                    .await
            } else {
                self.record_owner_submission(method, mutation_id, process)
                    .await
            };
            if let Err(error) = result {
                let pid = process.pid.map(|pid| pid.to_string()).unwrap_or_default();
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "owner.submission_record_failed",
                    &[
                        ("method", method),
                        ("command_id", mutation_id.unwrap_or_default()),
                        ("pid", &pid),
                        ("path", process.image_path.as_deref().unwrap_or_default()),
                    ],
                    Some(&error),
                );
            }
        }
        // Debug mode times every RPC at this single choke point. Standard
        // mode pays one Instant read and a branch; no parameters, prompts or
        // results ever enter the record.
        let started = std::time::Instant::now();
        let target = DispatchTarget::Registered(operation.handler);
        let result = self.dispatch(target, &params, &principal, context).await;
        let result = result.map_err(|mut error| {
            if error.code == ErrorCode::Invalid && method == "agent.get" {
                let id = match &principal {
                    Principal::Agent { id, .. } => id.as_str(),
                    _ => "a1",
                };
                let example = json!({"method":"agent.get","params":{"id":id}});
                error.message = format!("{}. Try {example}.", error.message).into();
            }
            error
        });
        // Every RPC is timed here for debug mode: method, elapsed
        // milliseconds and ok/error. The method vocabulary is ours; params
        // and results never enter the record.
        if crate::logging::is_debug() {
            let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            let mut fields: [(&str, u64); 2] = [("elapsed_ms", elapsed_ms), ("ok", 0)];
            if result.is_ok() {
                fields[1].1 = 1;
            }
            let policy = SecretPolicy::new(self.daemon_secrets());
            let method = registered_method(method).map_or("unsupported", |method| method.name);
            let log_principal = diagnostic_principal(&principal);
            let ids = [("principal", log_principal.as_str()), ("method", method)];
            match &result {
                Ok(_) => crate::logging::record_debug(&policy, "rpc.handled", &ids, &fields),
                Err(error) => {
                    crate::logging::record_debug_error(&policy, "rpc.failed", &ids, &fields, error)
                }
            }
        }
        result
    }

    async fn record_owner_submission(
        &self,
        method: &str,
        mutation_id: Option<&str>,
        process: &OwnerProcess,
    ) -> Result<()> {
        let mut store = if method == "task.gate.decide" {
            self.inner.store.lock_owner_gate().await?
        } else {
            self.inner.store.lock().await
        };
        self.commit_owner_submission_locked(&mut store, method, mutation_id, process)
    }

    fn commit_owner_submission_locked(
        &self,
        store: &mut eliot_store::Store,
        method: &str,
        mutation_id: Option<&str>,
        process: &OwnerProcess,
    ) -> Result<()> {
        let event = store.record_owner_submission(method, mutation_id, process, now_ms())?;
        self.publish_locked(&[event]);
        Ok(())
    }

    pub(super) async fn record_ready_owner_submission(
        &self,
        method: &str,
        mutation_id: Option<&str>,
        process: &OwnerProcess,
    ) -> Result<()> {
        use eliot_store::MAX_OWNER_SUBMISSION_GROUP;

        let queue = &self.inner.owner_submissions;
        let queued_at = std::time::Instant::now();
        let prior_wait = crate::rpc_latency::store_wait();
        let immediate = {
            let pending = queue.pending.lock_recover();
            // Reserve the writer before unlocking the queue. A ready record
            // already in the FIFO always precedes this submission.
            if pending.is_empty() {
                self.inner.store.try_lock().ok()
            } else {
                None
            }
        };
        if let Some(mut store) = immediate {
            crate::rpc_latency::set_store_wait(prior_wait + queued_at.elapsed());
            return self.commit_owner_submission_locked(&mut store, method, mutation_id, process);
        }
        let _slot = queue.slots.acquire().await.expect("audit slots stay open");
        let (reply, mut received) = oneshot::channel();
        {
            let mut pending = queue.pending.lock_recover();
            pending.retain(|write| !write.reply.is_closed());
            pending.push_back(PendingOwnerSubmission {
                input: (
                    method.to_owned(),
                    mutation_id.map(str::to_owned),
                    process.clone(),
                ),
                reply,
            });
        }
        loop {
            // One live RPC leads. If it is cancelled while acquiring the writer,
            // another waiter takes over with the same ready FIFO.
            let _flush = tokio::select! {
                biased;
                receipt = &mut received => {
                    let (result, acquired_at) = receipt.map_err(|_| {
                        Error::new(ErrorCode::Unknown, "Owner audit result was not delivered")
                    })?;
                    crate::rpc_latency::set_store_wait(
                        prior_wait + acquired_at.saturating_duration_since(queued_at),
                    );
                    return result;
                }
                guard = queue.flush.lock() => guard,
            };
            let mut store = self.inner.store.lock().await;
            let acquired_at = std::time::Instant::now();
            let (inputs, replies): (Vec<_>, Vec<_>) = {
                let mut pending = queue.pending.lock_recover();
                let count = pending.len().min(MAX_OWNER_SUBMISSION_GROUP);
                pending
                    .drain(..count)
                    .map(|write| (write.input, write.reply))
                    .unzip()
            };
            let results = store.record_owner_submission_group(&inputs, now_ms());
            for (result, reply) in results.into_iter().zip(replies) {
                let result = result.map(|event| self.publish_locked(&[event]));
                let _ = reply.send((result, acquired_at));
            }
        }
    }

    pub(crate) async fn handle_rpc_with_log_context(
        &self,
        request: &eliot_plugin::RpcRequest,
        peer: Option<crate::platform::custody::LocalPeer>,
    ) -> (Result<Value>, RpcLogContext) {
        let method = registered_method(&request.method)
            .map_or("unsupported", |method| method.name)
            .to_owned();
        let mut principal = "unauthenticated".to_owned();
        let result = if let Some(remote) = request
            .params
            .get("_auth")
            .and_then(|a| a.get("remote_call"))
            && remote.get("call_id") != Some(&request.id)
        {
            Err(Error::new(
                ErrorCode::NotAllowed,
                "remote call does not match its RPC request",
            ))
        } else {
            self.handle(
                &request.method,
                request.params.clone(),
                peer,
                &mut principal,
            )
            .await
        };
        (result, RpcLogContext { principal, method })
    }

    pub(crate) fn rpc_latency_method(request: &eliot_plugin::RpcRequest) -> Option<&'static str> {
        let method = registered_method(&request.method)?.name;
        match method {
            "swarm.wait" | "events.subscribe" | "inject.wait" | "turn.preview.watch" => None,
            "child.run"
                if <eliot_core::api::ChildRunRequest as serde::Deserialize>::deserialize(
                    &request.params["_payload"],
                )
                .is_ok_and(|request| request.effective_wait_ms() > 0) =>
            {
                None
            }
            "mail.inbox"
                if request.params["_payload"]["wait_ms"]
                    .as_u64()
                    .is_some_and(|wait| wait > 0) =>
            {
                None
            }
            _ => Some(method),
        }
    }

    pub(crate) fn record_rpc_latency(
        &self,
        method: &'static str,
        duration: Duration,
        store_wait: Duration,
    ) {
        self.inner
            .rpc_latencies
            .record(method, duration, store_wait);
    }

    pub(crate) fn record_store_admission(
        &self,
        method: &'static str,
        timing: crate::rpc_latency::StoreAdmissionTiming,
        response_encode: Duration,
    ) {
        self.inner
            .rpc_latencies
            .record_admission(method, timing, response_encode);
    }
}

pub(super) fn require_owner(principal: &Principal) -> Result<()> {
    if matches!(principal, Principal::Owner) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::NotAllowed,
            "method requires the owner principal",
        ))
    }
}

fn validate_rpc_intent(method: &str, intent: Option<Value>) -> Result<()> {
    use eliot_core::rpc::{RpcIntent, requires_explicit_write_intent};

    let intent = intent
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| Error::new(ErrorCode::Invalid, "invalid daemon RPC intent"))?;
    let operation = registered_method(method);
    if intent == Some(RpcIntent::Read) && operation.is_none_or(|method| method.mutates) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "method is not a read-only Swarm operation",
        ));
    }
    if intent.is_none() && operation.is_some() && requires_explicit_write_intent(method) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "method requires explicit write intent. Update the Swarm CLI or restart MCP with the current Swarm binary",
        )
        .with_where("daemon.rpc.intent"));
    }
    Ok(())
}

pub(super) fn diagnostic_principal(principal: &Principal) -> String {
    match principal {
        Principal::Owner => "owner".to_owned(),
        Principal::RemoteAccess(_, call) => call.identity.principal(),
        Principal::Swarm(name) => (*name).to_owned(),
        Principal::MemoryInference { client_id, .. } => format!("memory_inference:{client_id}"),
        Principal::Agent { id, generation } => format!("{id}#{generation}"),
        Principal::Attempt(scope, _) => format!("attempt:{}:{}", scope.attempt_id, scope.rev),
    }
}
pub(super) fn principal_name(principal: &Principal) -> String {
    match principal {
        Principal::Owner => "owner".to_owned(),
        Principal::RemoteAccess(_, call) => call.identity.principal(),
        Principal::Swarm(name) => (*name).to_owned(),
        Principal::MemoryInference { client_id, .. } => format!("memory_inference:{client_id}"),
        Principal::Agent { id, generation } => format!("agent:{id}:{generation}"),
        Principal::Attempt(scope, _) => format!("attempt:{}:{}", scope.attempt_id, scope.rev),
    }
}

pub(super) fn contains_known_secret(value: &Value, secrets: &SecretSet) -> bool {
    let secrets = secrets.lock_recover();
    contains_secret_value(value, &secrets)
}

pub(super) fn contains_known_secret_including_keys(value: &Value, secrets: &SecretSet) -> bool {
    let secrets = secrets.lock_recover();
    SecretPolicy::new(secrets.iter()).contains_value(value)
}

fn contains_secret_value(value: &Value, secrets: &HashSet<String>) -> bool {
    match value {
        Value::String(text) => secrets
            .iter()
            .any(|secret| !secret.is_empty() && text.contains(secret)),
        Value::Array(items) => items
            .iter()
            .any(|item| contains_secret_value(item, secrets)),
        Value::Object(object) => object
            .values()
            .any(|item| contains_secret_value(item, secrets)),
        _ => false,
    }
}

pub(super) fn required_text<'a>(params: &'a Value, field: &str) -> Result<&'a str> {
    params
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{field} must be a non-empty string"),
            )
        })
}

pub(super) fn optional_text<'a>(params: &'a Value, field: &str) -> Result<Option<&'a str>> {
    match params.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if !text.trim().is_empty() => Ok(Some(text)),
        _ => Err(Error::new(
            ErrorCode::Invalid,
            format!("{field} must be a non-empty string"),
        )),
    }
}

pub(super) fn reject_unknown_keys(params: &Value, allowed: &[&str], method: &str) -> Result<()> {
    let object = params.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            format!("{method} params must be an object"),
        )
    })?;
    reject_unknown_map_keys(object, allowed, method)
}

fn reject_unknown_map_keys(
    object: &serde_json::Map<String, Value>,
    allowed: &[&str],
    method: &str,
) -> Result<()> {
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        Err(Error::new(
            ErrorCode::Unsupported,
            format!("{method} field {key} is unsupported"),
        ))
    } else {
        Ok(())
    }
}

//! Caller authentication and command authority.
//!
//! Authentication binds a credential to its principal before RPC and command authorization.
use super::{Principal, Router, hierarchy::bind_agent_submit};
use crate::common::{OrJsonError, secure_eq};
use crate::platform::custody::LocalPeer;
use eliot_core::ErrorCode;
use eliot_core::api::{
    TaskPlanRequest,
    discovery::{Method, MethodHandler, MethodPrincipal},
};
use eliot_core::rpc::{DAEMON_RPC_PROTOCOL, DAEMON_RPC_PROTOCOL_FIELD, LEGACY_DAEMON_RPC_PROTOCOL};
use eliot_core::{Command, Error, RemoteAccessGrant, Result, SubmitCommand};
use eliot_plugin::sync::LockExt;
use serde_json::Value;

impl Router {
    pub(super) async fn authenticate(
        &self,
        method: &str,
        wire_params: Value,
        peer: Option<LocalPeer>,
    ) -> Result<(Principal, Value, Option<LocalPeer>)> {
        let mut envelope = wire_params.as_object().cloned().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "daemon params must contain an authentication envelope",
            )
        })?;
        let protocol = match envelope.remove(DAEMON_RPC_PROTOCOL_FIELD) {
            None => LEGACY_DAEMON_RPC_PROTOCOL,
            Some(value) => value.as_u64().ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "Daemon RPC protocol must be a positive integer",
                )
            })?,
        };
        if protocol != DAEMON_RPC_PROTOCOL {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("CLI RPC protocol {protocol} differs from daemon protocol {DAEMON_RPC_PROTOCOL}. Use the CLI from the running daemon's release."),
            ).with_where("daemon.rpc.protocol"));
        }
        let auth = envelope.remove("_auth").ok_or_else(|| {
            Error::new(ErrorCode::NotAllowed, "daemon call is missing credentials")
        })?;
        let payload = envelope
            .remove("_payload")
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "daemon call is missing its payload"))?;
        if let Some(timing) = envelope.remove("_timing")
            && !timing.is_boolean()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "daemon timing option must be boolean",
            ));
        }
        if !envelope.is_empty() || !payload.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "daemon call envelope is malformed",
            ));
        }
        let auth = auth
            .as_object()
            .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "daemon credentials are malformed"))?;
        let kind = auth.get("kind").and_then(Value::as_str).unwrap_or_default();
        if !auth_fields_are_exact(auth, kind) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "daemon credential fields are incomplete or conflicting",
            ));
        }
        let credential = auth
            .get("credential")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if credential.is_empty() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "daemon credentials are incomplete",
            ));
        }
        let mut owner_peer = None;
        let authenticated = match kind {
            "attempt" => {
                let digest = eliot_core::api::inference::sha256_hex(credential.as_bytes());
                let interrupt_digest = digest.clone();
                let interrupt_method = method.to_owned();
                let router = self.clone();
                let method = method.to_owned();
                let snapshot = self
                    .read_snapshot(move |store| {
                        let mut payload = payload;
                        let caller_field = eliot_core::rpc::task_caller_field(&method);
                        let caller =
                            caller_field.and_then(|key| payload.as_object_mut()?.remove(key));
                        let scope = router.attempt_auth_scope(store, &method, &digest, &payload)?;
                        if caller_field.is_some() {
                            let intent = store.task_runtime_intent(&scope)?.ok_or_else(|| {
                                Error::new(ErrorCode::StaleGeneration, "Task Attempt is unavailable")
                            })?;
                            let harness = &intent.attempt.route_binding.harness;
                            let id = caller
                                .as_ref()
                                .and_then(|v| v.get(harness))
                                .and_then(Value::as_str);
                            if eliot_core::api::HarnessCapabilities::of(harness)
                                .task_caller_identity
                                .is_some()
                                && (id.is_none() || id != intent.native_ref.as_deref())
                            {
                                return Err(Error::new(
                                    ErrorCode::NotAllowed,
                                    "Only the main session can submit this result. Report to your parent.",
                                ));
                            }
                        }
                        Ok((scope, digest, payload))
                    })
                    .await;
                let (scope, digest, payload) = match snapshot {
                    Ok(authenticated) => authenticated,
                    Err(error) => {
                        // A refused stale `task.done` means the executor works
                        // on while a newer revision waits for its turn end.
                        // The daemon ends that turn itself; anything else,
                        // including reads and other refusal reasons, never
                        // interrupts.
                        if error.code == ErrorCode::StaleRevision && interrupt_method == "task.done"
                        {
                            let router = self.clone();
                            tokio::spawn(async move {
                                router.interrupt_stale_task_turn(interrupt_digest).await;
                            });
                        }
                        return Err(error);
                    }
                };
                self.inner
                    .secrets
                    .lock_recover()
                    .insert(credential.to_owned());
                Ok((Principal::Attempt(scope, digest), payload))
            }
            "memory_inference" => {
                let client_id = auth
                    .get("client_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                eliot_core::api::inference::inference_client(client_id)?;
                let version = auth
                    .get("token_version")
                    .and_then(Value::as_i64)
                    .filter(|v| *v > 0)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::NotAllowed,
                            "Memory credential version is invalid",
                        )
                    })?;
                let client_id = client_id.to_owned();
                let (client_id, hash) = self
                    .read_snapshot(move |store| {
                        let hash = store.inference_token_hash(&client_id, version)?;
                        Ok((client_id, hash))
                    })
                    .await?;
                if !hash.is_some_and(|hash| {
                    secure_eq(
                        &hash,
                        &eliot_core::api::inference::sha256_hex(credential.as_bytes()),
                    )
                }) {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "Memory credential is invalid or revoked",
                    ));
                }
                self.inner
                    .secrets
                    .lock_recover()
                    .insert(credential.to_owned());
                Ok((
                    Principal::MemoryInference {
                        client_id,
                        token_version: version,
                    },
                    payload,
                ))
            }
            "owner" => {
                if secure_eq(credential, &self.inner.owner_token) {
                    owner_peer = self.inner.plugin_host.authorize_local_owner(peer).await?;
                    Ok((Principal::Owner, payload))
                } else {
                    Err(Error::new(
                        ErrorCode::NotAllowed,
                        "owner credential is invalid",
                    ))
                }
            }
            "remote_mcp" => {
                let expected =
                    self.inner.cloud_mcp_credential.get().ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "remote MCP is disabled")
                    })?;
                if !secure_eq(credential, expected) {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "remote MCP credential is invalid",
                    ));
                }
                let remote: eliot_core::RemoteCallContext =
                    serde_json::from_value(auth.get("remote_call").cloned().ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "remote MCP call context is missing")
                    })?)
                    .or_json_error(ErrorCode::NotAllowed, "invalid remote call context")?;
                remote.validate()?;
                let now = crate::common::now_ms();
                if remote.expires_at.saturating_mul(1_000) <= now.max(0) as u64 {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "remote Access identity is expired",
                    ));
                }
                let grant = crate::config::active_cloud_access_grant(
                    &self.inner.data_root,
                    &remote.identity,
                )?;
                Ok((Principal::RemoteAccess(grant, Box::new(remote)), payload))
            }
            "agent" => {
                let id = auth
                    .get("agent_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let generation =
                    auth.get("generation")
                        .and_then(Value::as_i64)
                        .ok_or_else(|| {
                            Error::new(ErrorCode::NotAllowed, "Agent generation is missing")
                        })?;
                if !self.inner.plugin_host.controls_generation(id, generation) {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "Agent generation has no live plugin owner",
                    ));
                }
                let lookup_id = id.to_owned();
                let presented = credential.to_owned();
                let agent = self
                    .read_snapshot(move |store| {
                        let token = store.get_agent_token(&lookup_id, generation)?;
                        if !token
                            .as_deref()
                            .is_some_and(|known| secure_eq(&presented, known))
                        {
                            return Err(Error::new(
                                ErrorCode::NotAllowed,
                                "Agent credential is invalid or revoked",
                            ));
                        }
                        store.get_agent(&lookup_id)?.ok_or_else(|| {
                            Error::new(
                                ErrorCode::NotFound,
                                format!("Agent {lookup_id} was not found"),
                            )
                        })
                    })
                    .await?;
                if agent.generation != generation || agent.is_terminal() {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "Agent credential does not match a live generation",
                    ));
                }
                if !self.inner.plugin_host.controls_generation(id, generation) {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "Agent generation lost its live plugin owner during authentication",
                    ));
                }
                {
                    self.inner
                        .agent_credentials
                        .lock_recover()
                        .insert((id.to_owned(), generation), credential.to_owned());
                    self.inner
                        .secrets
                        .lock_recover()
                        .insert(credential.to_owned());
                }
                Ok((
                    Principal::Agent {
                        id: id.to_owned(),
                        generation,
                    },
                    payload,
                ))
            }
            _ => Err(Error::new(
                ErrorCode::NotAllowed,
                "daemon principal is unsupported",
            )),
        };
        authenticated.map(|(principal, payload)| (principal, payload, owner_peer))
    }

    fn attempt_auth_scope(
        &self,
        store: &eliot_store::Store,
        method: &str,
        digest: &str,
        payload: &Value,
    ) -> Result<eliot_core::CommandScope> {
        let replay = match method {
            "task.verdict" => match payload.get("id").and_then(Value::as_str) {
                Some(id) => store.task_verdict_replay_scope(digest, id)?,
                None => None,
            },
            "task.done" | "task.note" | "task.blocked" => {
                match serde_json::from_value::<eliot_core::TaskFactRequest>(payload.clone()) {
                    Ok(request) => store.task_fact_replay_scope(digest, method, &request)?,
                    Err(_) => None,
                }
            }
            _ => None,
        };
        if let Some(scope) = replay {
            return Ok(scope);
        }

        let current = if method == "task.verdict" {
            store.task_verdict_scope(digest)
        } else {
            store.task_credential_scope(digest)
        };
        let current = current.and_then(|scope| {
            if self.inner.plugin_host.controls_task_attempt(&scope) {
                Ok(scope)
            } else if method == "task.verdict" {
                Err(eliot_store::verdict_assignment_unavailable())
            } else {
                Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "Task Attempt has no live Runtime",
                ))
            }
        });
        match current {
            Err(error) if method == "task.plan" => {
                let request = serde_json::from_value::<TaskPlanRequest>(payload.clone())
                    .map_err(|_| error.clone())?;
                store.task_plan_replay_scope(digest, &request)?.ok_or(error)
            }
            result => result,
        }
    }

    /// Recheck a remote caller against its current Grant, as at admission,
    /// in the same Store read as the result, including after a long poll.
    pub(super) fn reauthorize_remote_on(
        &self,
        store: &eliot_store::Store,
        principal: &Principal,
        method: &str,
        params: &Value,
    ) -> Result<Option<RemoteAccessGrant>> {
        let Principal::RemoteAccess(_, remote) = principal else {
            return Ok(None);
        };
        let grant = self.current_remote_grant(remote, method)?;
        Self::authorize_remote_scope_on(store, &grant, method, params)?;
        Ok(Some(grant))
    }

    pub(super) fn current_remote_grant(
        &self,
        remote: &eliot_core::RemoteCallContext,
        method: &str,
    ) -> Result<RemoteAccessGrant> {
        let now = crate::common::now_ms();
        if remote.expires_at.saturating_mul(1_000) <= now.max(0) as u64 {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote Access identity is expired",
            ));
        }
        let grant =
            crate::config::active_cloud_access_grant(&self.inner.data_root, &remote.identity)?;
        authorize_remote_method(&grant, eliot_core::api::discovery::method(method), now)?;
        Ok(grant)
    }

    /// Check the Project scope of a remote manager call before its handler.
    /// Each remote method names where its Project comes from; a method
    /// without a rule is refused. Store admissions recheck mutations in
    /// their transaction.
    pub(super) async fn authorize_remote_scope(
        &self,
        grant: &RemoteAccessGrant,
        method: &str,
        params: &Value,
    ) -> Result<()> {
        let (grant, method, params) = (grant.clone(), method.to_owned(), params.clone());
        self.read_snapshot(move |store| {
            Self::authorize_remote_scope_on(store, &grant, &method, &params)
        })
        .await
    }

    fn authorize_remote_scope_on(
        store: &eliot_store::Store,
        grant: &RemoteAccessGrant,
        method: &str,
        params: &Value,
    ) -> Result<()> {
        let text = |field: &str| params.get(field).and_then(Value::as_str);
        let denied = |reason| Error::new(ErrorCode::NotAllowed, reason);
        let project = |project: Option<&str>| {
            let project = project.ok_or_else(|| denied("request has no Project scope"))?;
            if !grant.allows_project(project) {
                return Err(denied("Project is outside the remote Grant"));
            }
            if store.get_project_registration("owner", project)?.is_none() {
                return Err(denied("Project is not registered"));
            }
            Ok(())
        };
        // A Task or Agent outside the Grant is refused like a missing one.
        let task = |task: Option<&str>| {
            let task = task.ok_or_else(|| denied("request has no Task scope"))?;
            match store.task_definition(task) {
                Ok((task, _)) => project(Some(&task.project_id)),
                Err(error) if error.code == ErrorCode::NotFound => {
                    Err(denied("Task does not exist"))
                }
                Err(error) => Err(error),
            }
        };
        let agent = |agent: Option<&str>| {
            let agent = agent.ok_or_else(|| denied("request has no Agent scope"))?;
            match store.get_agent(agent) {
                Ok(Some(agent)) => project(Some(&agent.project)),
                Ok(None) => Err(denied("Agent does not exist")),
                Err(error) if error.code == ErrorCode::Invalid => {
                    Err(denied("request has an invalid Agent scope"))
                }
                Err(error) => Err(error),
            }
        };
        let definition = |definition: &eliot_core::api::TaskDefinition| {
            project(Some(&definition.project_id))?;
            for dependency in &definition.depends {
                task(Some(dependency))?;
            }
            Ok(())
        };
        match method {
            // Discovery reads the registry. Mail checks every recipient in
            // its Store transaction after validating the request.
            "api.methods" | "api.help" | "mail.send" => Ok(()),
            // An unfiltered task.list scopes each row in its Store query.
            "task.list" => match text("project_id") {
                Some(project_id) => project(Some(project_id)),
                None => Ok(()),
            },
            // A malformed definition gets its field error, not a scope refusal.
            "task.create" => {
                let request: eliot_core::api::TaskCreateRequest =
                    eliot_core::api::discovery::decode_params(params.clone())?;
                request.validate()?;
                definition(&request.definition)
            }
            "task.edit" => {
                let request: eliot_core::api::TaskEditRequest =
                    eliot_core::api::discovery::decode_params(params.clone())?;
                request.validate()?;
                task(Some(&request.task_id))?;
                definition(&request.definition)
            }
            "task.get"
            | "task.gate.get"
            | "task.turn_control.get"
            | "task.cancel"
            | "task.stop"
            | "task.resume"
            | "task.steer"
            | "task.interrupt"
            | "task.gate.decide"
            | "task.manager.start" => task(text("task_id")),
            "project.overview" => project(text("project")),
            "agent.list" => {
                project(text("project"))?;
                for field in ["parent", "root"] {
                    if let Some(id) = text(field) {
                        agent(Some(id))?;
                    }
                }
                Ok(())
            }
            "agent.get" | "agent.result" => agent(text("id")),
            "mail.inbox" => match text("agent").and_then(|address| address.strip_prefix("task:")) {
                Some(id) => task(Some(id)),
                None => agent(text("agent")),
            },
            "usage.summary" => match (text("agent"), text("project"), text("root")) {
                (Some(id), None, None) | (None, None, Some(id)) => agent(Some(id)),
                (None, Some(_), None) => project(text("project")),
                _ => Err(denied("request has no permitted usage scope")),
            },
            _ => Err(Error::new(
                ErrorCode::NotAllowed,
                "method has no remote Project scope",
            )),
        }
    }
}

impl Principal {
    pub(super) fn admission_caller(&self) -> crate::rpc_latency::AdmissionCaller {
        use crate::rpc_latency::AdmissionCaller;
        match self {
            Principal::RemoteAccess(grant, call) => AdmissionCaller::Remote {
                call: call.clone(),
                grant_revision: grant.revision,
            },
            _ => AdmissionCaller::Local(super::principal_name(self)),
        }
    }

    pub(super) fn task_caller(&self) -> crate::rpc_latency::AdmissionCaller {
        match self {
            Principal::Agent { .. } => {
                crate::rpc_latency::AdmissionCaller::ProjectManager(super::principal_name(self))
            }
            _ => self.admission_caller(),
        }
    }
}

pub(super) fn authorize_rpc_method(
    principal: &Principal,
    method: &str,
    operation: Option<&Method>,
) -> Result<()> {
    use MethodPrincipal as Role;

    let role = match principal {
        Principal::Owner => Role::Owner,
        Principal::RemoteAccess(grant, _) => {
            return authorize_remote_method(grant, operation, crate::common::now_ms());
        }
        Principal::Swarm(_) => Role::Swarm,
        Principal::MemoryInference { .. } => Role::MemoryInference,
        Principal::Agent { .. } => Role::Agent,
        Principal::Attempt(..) => Role::Attempt,
    };
    if operation.is_some_and(|op| op.principals.contains(&role)) {
        return Ok(());
    }
    // Preserve the existing refusal for unknown names in the reserved inference namespace.
    let memory_only = operation.map_or_else(
        || method.starts_with("inference.") && !method.starts_with("inference.client."),
        |op| op.principals == [Role::MemoryInference],
    );
    let message = match role {
        Role::MemoryInference if memory_only => return Ok(()),
        Role::MemoryInference => "Memory credentials grant inference methods only",
        _ if memory_only => "inference requires a Memory principal",
        Role::Swarm => "Swarm service principals cannot invoke RPC methods",
        _ if operation.is_some_and(|op| op.principals == [Role::Attempt]) => {
            "method requires an authenticated Task Attempt"
        }
        Role::Agent
            if operation.is_some_and(|op| op.principals == [Role::Owner] && !op.mutates) =>
        {
            "Owner-only read. For Agent-scoped information, use api.identity, who, or agent.get on yourself."
        }
        Role::Attempt => "method is outside the Task Attempt grant",
        _ if operation.is_none() => return Ok(()),
        _ if operation.is_some_and(|op| op.handler == MethodHandler::ArtifactRegister) => {
            "only Agents register artifacts"
        }
        _ => "method requires the owner principal",
    };
    Err(Error::new(ErrorCode::NotAllowed, message))
}

fn authorize_remote_method(
    grant: &RemoteAccessGrant,
    operation: Option<&Method>,
    now: i64,
) -> Result<()> {
    let denied = |reason| Error::new(ErrorCode::NotAllowed, reason);
    let op = operation.ok_or_else(|| denied("requested method is not registered"))?;
    if !op.remote || !op.principals.contains(&MethodPrincipal::RemoteManager) {
        return Err(denied("registered method does not permit remote access"));
    }
    if !grant.allows(op.name, now) {
        return Err(denied(
            "method is missing from the remote Grant or the Grant expired",
        ));
    }
    Ok(())
}

fn auth_fields_are_exact(auth: &serde_json::Map<String, Value>, kind: &str) -> bool {
    let fields: &[&str] = match kind {
        "owner" => &["kind", "credential"],
        "remote_mcp" => &["kind", "credential", "remote_call"],
        "memory_inference" => &["kind", "client_id", "token_version", "credential"],
        "agent" => &["kind", "agent_id", "generation", "credential"],
        "attempt" => &["kind", "credential"],
        _ => return false,
    };
    auth.len() == fields.len() && fields.iter().all(|field| auth.contains_key(*field))
}

pub(super) fn authorize_command(principal: &Principal, request: &mut SubmitCommand) -> Result<()> {
    if request.verb == "git.publish" {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.publish has retired. Publish the checked Task Candidate through its workflow merge Gate.",
        ));
    }
    if request.verb == "run" {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Run commands have retired. Use accepted Task or message triggers.",
        ));
    }
    if matches!(principal, Principal::Swarm(_)) {
        if request.verb != "send"
            || request.target.is_none()
            || request.expected_generation.is_none()
            || request.expected_turn_id.is_some()
            || request.selector.is_some()
            || request.request_id.is_some()
            || request.probe
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Swarm service principal may submit only generation-bound send commands",
            ));
        }
        return Ok(());
    }
    // Model and effort authority never delegates: only the Owner may
    // reconfigure a retained Agent.
    if matches!(request.verb.as_str(), "configure" | "compact")
        && !matches!(principal, Principal::Owner)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            format!("{} requires the Owner principal", request.verb),
        ));
    }
    let Principal::Agent { id, generation } = principal else {
        return Ok(());
    };
    bind_agent_submit(id, *generation, request)
}

pub(super) fn authorize_command_read_self(principal: &Principal, command: &Command) -> Result<()> {
    if matches!(principal, Principal::Swarm(_)) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Swarm service principal cannot read commands",
        ));
    }
    if let Principal::Agent { id, generation } = principal
        && (command.target.as_deref() != Some(id.as_str())
            || command
                .generation
                .is_some_and(|actual| actual != *generation))
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "command is outside the caller's scope",
        ));
    }
    Ok(())
}

pub(super) fn authorize_agent_read_self(
    principal: &Principal,
    id: &str,
    generation: Option<i64>,
) -> Result<()> {
    if matches!(principal, Principal::Swarm(_)) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Swarm service principal cannot read Agents",
        ));
    }
    if let Principal::Agent {
        id: own_id,
        generation: own_generation,
    } = principal
        && (id != own_id || generation.is_some_and(|actual| actual != *own_generation))
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Agent read is outside the caller's scope",
        ));
    }
    Ok(())
}

//! Caller authentication and command authority.
//!
//! `authenticate` decodes the daemon credential envelope into a Principal,
//! `authorize_rpc_method` gates Run credentials to `command.get`, and the
//! `authorize_*` helpers scope command submit and read paths to the caller.
//! Rule-action shape validation stays with submission preparation in the
//! parent module; Agent submit policy stays in `hierarchy`.
use super::{
    Principal, Router, hierarchy::bind_agent_submit, validate_rule_launch_action,
    validate_rule_resume_action,
};
use crate::common::secure_eq;
use crate::platform::custody::LocalPeer;
use eliot_core::ErrorCode;
use eliot_core::api::{
    TaskPlanRequest,
    discovery::{Method, MethodHandler, MethodPrincipal},
};
use eliot_core::{Command, Error, Result, SubmitCommand};
use eliot_core::{is_coordination_verb, is_request_reply_verb, is_user_event_verb};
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
                let verdict_replay = if method == "task.verdict" {
                    let store = self.inner.store.lock().await;
                    payload
                        .get("id")
                        .and_then(Value::as_str)
                        .map(|id| store.task_verdict_replay_scope(&digest, id))
                        .transpose()?
                        .flatten()
                } else {
                    None
                };
                let current = self
                    .inner
                    .store
                    .lock()
                    .await
                    .task_credential_scope(&digest)
                    .and_then(|scope| {
                        if self.inner.plugin_host.controls_task_attempt(&scope) {
                            Ok(scope)
                        } else {
                            Err(Error::new(
                                ErrorCode::StaleGeneration,
                                "Task Attempt has no live Runtime",
                            ))
                        }
                    });
                let scope = match verdict_replay {
                    Some(scope) => scope,
                    None => match current {
                        Ok(scope) => scope,
                        Err(error) if method == "task.plan" => {
                            let request =
                                serde_json::from_value::<TaskPlanRequest>(payload.clone())
                                    .map_err(|_| error.clone())?;
                            self.inner
                                .store
                                .lock()
                                .await
                                .task_plan_replay_scope(&digest, &request)?
                                .ok_or(error)?
                        }
                        Err(error) => return Err(error),
                    },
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
                let hash = self
                    .inner
                    .store
                    .lock()
                    .await
                    .inference_token_hash(client_id, version)?;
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
                        client_id: client_id.to_owned(),
                        token_version: version,
                    },
                    payload,
                ))
            }
            "owner" => {
                if secure_eq(credential, &self.inner.owner_token) {
                    owner_peer = self.inner.plugin_host.authorize_local_owner(peer).await?;
                    if let Some(remote) = auth.get("remote_call") {
                        let remote: eliot_core::RemoteCallContext =
                            serde_json::from_value(remote.clone()).map_err(|_| {
                                Error::new(ErrorCode::NotAllowed, "invalid remote context")
                            })?;
                        remote.validate()?;
                        let (issuer, audience) =
                            crate::config::load_cloud_access_config(&self.inner.data_root)?;
                        if remote.identity.issuer != issuer
                            || remote.expires_at.saturating_mul(1_000)
                                <= crate::common::now_ms().max(0) as u64
                        {
                            return Err(Error::new(
                                ErrorCode::NotAllowed,
                                "remote context is expired or has a different Access binding",
                            ));
                        }
                        if remote.identity.audience != audience {
                            let grant =
                                crate::config::load_remote_manager_grants(&self.inner.data_root)?
                                    .into_iter()
                                    .find(|grant| {
                                        grant.audience == remote.identity.audience
                                            && secure_eq(&grant.subject, &remote.identity.subject)
                                    })
                                    .ok_or_else(|| {
                                        Error::new(
                                            ErrorCode::NotAllowed,
                                            "Access identity has no matching remote manager grant",
                                        )
                                    })?;
                            return Ok((Principal::RemoteManager(grant), payload, owner_peer));
                        }
                    }
                    Ok((Principal::Owner, payload))
                } else {
                    Err(Error::new(
                        ErrorCode::NotAllowed,
                        "owner credential is invalid",
                    ))
                }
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
                let stored_token = {
                    let store = self.inner.store.lock().await;
                    store.get_agent_token(id, generation)?
                };
                if !stored_token
                    .as_deref()
                    .is_some_and(|known| secure_eq(credential, known))
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "Agent credential is invalid or revoked",
                    ));
                }
                let agent = {
                    let store = self.inner.store.lock().await;
                    store.get_agent(id)?
                }
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
                })?;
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
            "run" => {
                let run_command_id = auth
                    .get("run_command_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.trim().is_empty() && !id.contains('\0'))
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "Run command id is invalid")
                    })?;
                let _saved_principal = self
                    .inner
                    .run_credentials
                    .authenticate(run_command_id, credential)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::NotAllowed,
                            "Run credential is invalid or revoked",
                        )
                    })?;
                Ok((
                    Principal::Run {
                        run_command_id: run_command_id.to_owned(),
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
}

pub(super) fn authorize_rpc_method(
    principal: &Principal,
    method: &str,
    operation: Option<&Method>,
) -> Result<()> {
    use MethodPrincipal as Role;

    let role = match principal {
        Principal::Owner => Role::Owner,
        Principal::RemoteManager(_) => Role::RemoteManager,
        Principal::Swarm(_) => Role::Swarm,
        Principal::MemoryInference { .. } => Role::MemoryInference,
        Principal::Agent { .. } => Role::Agent,
        Principal::Attempt(..) => Role::Attempt,
        Principal::ProjectRule { .. } => Role::ProjectRule,
        Principal::Run { .. } => Role::Run,
    };
    if operation.is_some_and(|op| {
        op.principals.contains(&role) && (role != Role::RemoteManager || op.remote)
    }) {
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
        Role::Run => "Run credentials may call only command.get",
        Role::Attempt => "method is outside the Task Attempt grant",
        Role::RemoteManager => "method is outside the remote manager grant",
        _ if operation.is_none() => return Ok(()),
        _ if operation.is_some_and(|op| op.handler == MethodHandler::ChildRun) => {
            "child.run requires a current Agent principal"
        }
        _ if operation.is_some_and(|op| op.handler == MethodHandler::ArtifactRegister) => {
            "only Agents register artifacts"
        }
        _ => "method requires the owner principal",
    };
    Err(Error::new(ErrorCode::NotAllowed, message))
}

fn auth_fields_are_exact(auth: &serde_json::Map<String, Value>, kind: &str) -> bool {
    if kind == "owner" && auth.contains_key("remote_call") {
        return auth.len() == 3 && auth.contains_key("credential");
    }
    let fields: &[&str] = match kind {
        "owner" => &["kind", "credential"],
        "memory_inference" => &["kind", "client_id", "token_version", "credential"],
        "agent" => &["kind", "agent_id", "generation", "credential"],
        "attempt" => &["kind", "credential"],
        "run" => &["kind", "run_command_id", "credential"],
        _ => return false,
    };
    auth.len() == fields.len() && fields.iter().all(|field| auth.contains_key(*field))
}

pub(super) fn authorize_command(principal: &Principal, request: &mut SubmitCommand) -> Result<()> {
    if request.verb == "git.publish" && !matches!(principal, Principal::ProjectRule { .. }) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.publish is available only to an approved project rule",
        ));
    }
    if let Principal::ProjectRule { registration } = principal {
        if matches!(
            request.verb.as_str(),
            "git.fetch" | "git.integrate" | "git.publish"
        ) {
            if !registration
                .actions
                .iter()
                .any(|action| action == &request.verb)
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    format!("project rule is not approved for {}", request.verb),
                ));
            }
            if request.has_agent_bindings() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("{} command must be targetless and unbound", request.verb),
                ));
            }
            return Ok(());
        }
        if request.verb == "run" {
            if !registration.actions.iter().any(|action| action == "run") {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "project rule is not approved for run",
                ));
            }
            if request.has_agent_bindings() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "Run command must be targetless and unbound",
                ));
            }
            return Ok(());
        }
        if is_user_event_verb(request.verb.as_str()) {
            if !registration
                .actions
                .iter()
                .any(|action| action == &request.verb)
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "project rule is not approved for this action",
                ));
            }
            if request.has_agent_bindings() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "notify/emit command must be targetless and unbound",
                ));
            }
            return Ok(());
        }
        if is_coordination_verb(request.verb.as_str()) {
            if !registration.actions.iter().any(|action| {
                action == &request.verb || (request.verb == "mail.send" && action == "msg.send")
            }) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "project rule is not approved for this action",
                ));
            }
            if request.has_agent_bindings() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "mail.send/var.set command must be targetless and unbound",
                ));
            }
            return Ok(());
        }
        if request.verb == "launch" {
            return validate_rule_launch_action(request, Some(registration));
        }
        if request.verb == "resume" {
            return validate_rule_resume_action(request, Some(registration));
        }
        if !super::project_rule_action_binds_agent_target(request.verb.as_str())
            || !registration
                .actions
                .iter()
                .any(|action| action == &request.verb)
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project rule is not approved for this action",
            ));
        }
        if request.target.is_none() || request.expected_generation.is_none() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "project action requires its frozen Agent and generation",
            ));
        }
        if is_request_reply_verb(request.verb.as_str())
            && (request
                .expected_turn_id
                .as_deref()
                .is_none_or(str::is_empty)
                || request.request_id.as_deref().is_none_or(str::is_empty))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "project request reply requires its captured turn and request",
            ));
        }
        return Ok(());
    }
    if matches!(principal, Principal::Owner) && request.verb == "run" {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "standalone Owner Run submission is unsupported",
        ));
    }
    if matches!(principal, Principal::Run { .. }) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Run credentials cannot submit commands",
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
    // reconfigure a retained Agent. Project rules already fall out above;
    // this also fences every Agent principal before scoped submit rules.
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
    if matches!(principal, Principal::RemoteManager(_))
        && super::principal_name(principal) != command.principal
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "command is outside the remote manager grant",
        ));
    }
    if matches!(principal, Principal::ProjectRule { .. }) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project rule authority cannot read commands",
        ));
    }
    if matches!(principal, Principal::Swarm(_)) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Swarm service principal cannot read commands",
        ));
    }
    if let Principal::Run { run_command_id, .. } = principal
        && command.id.as_str() != run_command_id.as_str()
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Run credentials are scoped to their own command",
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
    if matches!(principal, Principal::Run { .. }) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Run credentials cannot read Agents",
        ));
    }
    if matches!(principal, Principal::ProjectRule { .. }) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project rule authority cannot read Agents",
        ));
    }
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

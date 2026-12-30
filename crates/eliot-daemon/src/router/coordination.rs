//! Addressed mail, mailbox reads and shared variables (L5.1).
//!
//! Queueing, bounds, acknowledgement and compare-and-swap live in the Store;
//! the Router only authenticates the caller, rejects known credentials in
//! payloads, publishes committed events, and wakes eligible Agents through
//! the ordinary `send` path. Task mail can steer the current turn or join the
//! next ordinary input.

use super::{
    Principal, Router, RpcParams, RpcReply, contains_known_secret_including_keys, principal_name,
};
use crate::common::now_ms;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use eliot_core::{
    AgentState, Error, Event, Result,
    api::{
        MailAckRequest, MailAckResponse, MailDelivery, MailInboxRequest, MailInboxResponse,
        MailReadRequest, MailSendRequest, MailSendResponse, VarGetRequest, VarGetResponse,
        VarListRequest, VarListResponse, VarSetRequest, VarSetResponse,
    },
};
use eliot_store::MailSendResult;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

pub(super) fn changed_var(event: &Event) -> Option<VarSetResponse> {
    if event.kind != "var.changed" {
        return None;
    }
    VarSetResponse::deserialize(&event.data).ok()
}

pub(super) fn decode_coordination_request<T>(
    params: &Value,
    secrets: &crate::redaction::SecretSet,
    method: &str,
    validate: fn(&T) -> Result<()>,
) -> Result<T>
where
    T: DeserializeOwned + schemars::JsonSchema,
{
    if contains_known_secret_including_keys(params, secrets) {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            format!("{method} request contains a known credential"),
        ));
    }
    let request: T = eliot_core::api::discovery::decode_params(params.clone())?;
    validate(&request)?;
    Ok(request)
}

fn wake_enabled(snapshot: &Value) -> bool {
    snapshot
        .get("wake_on_mail")
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

impl Router {
    pub(super) async fn mail_send(
        &self,
        params: RpcParams<'_, MailSendRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<MailSendResponse>> {
        let request = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "mail.send",
                MailSendRequest::validate,
            )
        })?;
        let change = {
            let mut store = self.inner.store.admission().await;
            let change = store.mail_send(
                &principal.admission_caller(),
                &request,
                self.inner.mail.limits(),
                now_ms(),
            )?;
            self.publish_locked(&change.events);
            change
        };
        let response = self.mail_send_finish(&request, change).await?;
        RpcReply::encode_internal(response, "mail delivery could not be encoded")
    }

    pub(super) fn service_mail_locked(
        &self,
        store: &mut crate::rpc_latency::StoreAdmission<'_>,
        request: &MailSendRequest,
    ) -> Result<MailSendResult> {
        let change = store.mail_send_as_swarm(request, self.inner.mail.limits(), now_ms())?;
        self.publish_locked(&change.events);
        Ok(change)
    }

    pub(super) async fn mail_send_finish(
        &self,
        request: &MailSendRequest,
        change: MailSendResult,
    ) -> Result<MailSendResponse> {
        self.signal_progress();
        if request.wake {
            self.wake_recipients(&change.value).await;
        }
        Ok(change.value)
    }

    pub(super) async fn mail_inbox(
        &self,
        params: RpcParams<'_, MailInboxRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<MailInboxResponse>> {
        let request = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "mail.inbox",
                MailInboxRequest::validate,
            )
        })?;
        // A remote manager reads a granted Agent's mailbox as the Owner.
        let name = match principal {
            Principal::RemoteAccess(..) => "owner".to_owned(),
            _ => principal_name(principal),
        };
        // The Store checks a named predecessor against the caller's exact
        // handoff chain. Wake on the mailbox whose page it serves.
        let mailbox = match principal {
            Principal::Agent { id, .. } => request.agent.clone().or_else(|| Some(id.clone())),
            Principal::Attempt(scope, _) => Some(format!("task:{}", scope.task)),
            _ => request.agent.clone(),
        };
        let mut poll = self.long_poll(request.wait_ms);
        let scope = serde_json::json!({ "agent": mailbox });
        let response = loop {
            // Recheck the Grant in the fresh snapshot after every wake.
            let (router, principal, scope) = (self.clone(), principal.clone(), scope.clone());
            let (name, request) = (name.clone(), request.clone());
            let page = self
                .read_snapshot(move |store| {
                    router.reauthorize_remote_on(store, &principal, "mail.inbox", &scope)?;
                    store.mail_inbox(&name, &request)
                })
                .await?;
            if !page.deliveries.is_empty()
                || !poll
                    .wake(|event| {
                        event.kind == "mail.delivered"
                            && mailbox.as_ref().is_some_and(|address| {
                                event.agent.as_ref() == Some(address)
                                    || event.data.get("recipient").and_then(Value::as_str)
                                        == Some(address)
                            })
                    })
                    .await?
            {
                break page;
            }
        };
        RpcReply::encode_internal(response, "mail inbox could not be encoded")
    }

    pub(super) async fn mail_read(
        &self,
        params: RpcParams<'_, MailReadRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<MailDelivery>> {
        let request = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "mail.read",
                MailReadRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        let read = request.clone();
        let response: MailDelivery = self
            .read_snapshot(move |store| store.mail_read(&name, &read))
            .await?;
        RpcReply::encode_internal(response, "mail delivery could not be encoded")
    }

    pub(super) async fn mail_ack(
        &self,
        params: RpcParams<'_, MailAckRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<MailAckResponse>> {
        let request = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "mail.ack",
                MailAckRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        let change = {
            let change = self.inner.store.mail_ack(&name, &request).await?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        RpcReply::encode_internal(change.value, "mail acknowledgement could not be encoded")
    }

    pub(super) async fn var_set(
        &self,
        params: RpcParams<'_, VarSetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<VarSetResponse>> {
        let request = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "var.set",
                VarSetRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        let change = {
            let mut store = self.inner.store.admission().await;
            let change = store.var_set(&name, &request, now_ms())?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        RpcReply::encode_internal(change.value, "variable write could not be encoded")
    }

    pub(super) async fn var_list(
        &self,
        params: RpcParams<'_, VarListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<VarListResponse>> {
        let request = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "var.list",
                VarListRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        let page = self
            .read_snapshot(move |store| store.var_list(&name, &request))
            .await?;
        RpcReply::encode_internal(page, "variable list could not be encoded")
    }

    pub(super) async fn var_get(
        &self,
        params: RpcParams<'_, VarGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<VarGetResponse>> {
        let request = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "var.get",
                VarGetRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        // `after_version` waits until the version differs; an absent row
        // reads as version 0, so only `not_found` is a waitable state.
        let mut poll = self.long_poll(request.wait_ms);
        let read = loop {
            let (caller, query) = (name.clone(), request.clone());
            let (scope, result) = self
                .read_snapshot(move |store| {
                    let scope = store.var_scope_encoded(&caller, query.scope.as_deref())?;
                    Ok((scope, store.var_get(&caller, &query)))
                })
                .await?;
            let read = match result {
                Err(error) if error.code != ErrorCode::NotFound => return Err(error),
                read => read,
            };
            let version = read.as_ref().map_or(0, |response| response.version);
            if request
                .after_version
                .is_none_or(|baseline| version != baseline)
                || !poll
                    .wake(|event| {
                        changed_var(event).is_some_and(|change| {
                            change.scope == scope && change.key == request.key
                        })
                    })
                    .await?
            {
                break read;
            }
        };
        let response = read?;
        RpcReply::encode_internal(response, "variable read could not be encoded")
    }

    pub(super) async fn wake_recipients(&self, response: &MailSendResponse) {
        for delivery in &response.deliveries {
            if let Some(task) = delivery.recipient.strip_prefix("task:") {
                if let Err(error) = self.offer_task_mail(task, &delivery.delivery_id).await {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "task.mail_unconfirmed",
                        &[("context_id", task), ("delivery", &delivery.delivery_id)],
                        Some(&error),
                    );
                }
            } else {
                self.offer_notice(&delivery.recipient).await;
            }
        }
    }

    async fn offer_task_mail(&self, task: &str, delivery: &str) -> Result<()> {
        let host = &self.inner.plugin_host;
        let scope = self
            .inner
            .store
            .read(|reader| reader.live_task_mail_scope(task))?;
        if !host.controls_task_attempt(&scope) {
            return Ok(());
        }
        let Some((admission, action)) = self
            .inner
            .store
            .admit_live_task_mail(&scope, delivery)
            .await?
        else {
            return Ok(());
        };
        self.inner
            .store
            .admission()
            .await
            .check_task_turn_dispatch(&admission)?;
        host.dispatch_task_turn_control(&admission, action).await
    }

    /// A busy Agent queues this ordinary send behind its current turn.
    pub(super) async fn offer_notice(&self, recipient: &str) {
        let agent = {
            let store = self.inner.store.admission().await;
            match store.get_agent(recipient) {
                Ok(Some(agent)) => agent,
                _ => return,
            }
        };
        if !wake_enabled(&agent.profile_snapshot)
            || agent.generation < 1
            || agent.archived
            || agent.is_terminal()
            || agent.state == AgentState::Waiting
        {
            return;
        }
        if !self
            .inner
            .plugin_host
            .controls_generation(recipient, agent.generation)
        {
            return;
        }
        let notice_id = ulid::Ulid::generate().to_string();
        let args =
            json!({"text": "Read the attached mail and reply if needed.", "notice_kind": "mail"});
        let params = json!({
            "id": notice_id,
            "target": recipient,
            "verb": "send",
            "expected_generation": agent.generation,
            "args": args,
        });
        if let Ok(request) = eliot_core::api::discovery::decode_params(params) {
            let _ = self
                .submit_decoded(request, &Principal::Owner, Default::default())
                .await;
        }
    }
}

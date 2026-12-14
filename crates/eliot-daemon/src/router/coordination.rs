//! Addressed mail, mailbox reads and shared variables (L5.1).
//!
//! Queueing, bounds, acknowledgement and compare-and-swap live in the Store;
//! the Router only authenticates the caller, rejects known credentials in
//! payloads, publishes committed events, and fans out at most one wake
//! notice per Agent through the ordinary `send` path. Task mail can steer
//! the current turn or join the next ordinary input. An Agent
//! notice carries Store-selected mail content only when the complete
//! presentation fits; otherwise it carries the unread count. Every suppression
//! gate simply skips it.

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
use eliot_store::{MailSendOutcome, MailSendResult, OwnerProcess};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::{
    sync::watch,
    time::{Duration, MissedTickBehavior, interval},
};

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
        let response = match principal {
            // A remote manager's mail is Owner mail inside its Grant fence;
            // the Store checks every recipient's Project.
            Principal::RemoteAccess(..) => {
                let caller = principal.admission_caller();
                let limits = self.inner.mail.limits();
                let change = {
                    let mut store = self.inner.store.admission().await;
                    let change = store.mail_send(&caller, &request, limits, now_ms())?;
                    if change.outcome == MailSendOutcome::Fresh {
                        self.publish_locked(&change.events);
                    }
                    change
                };
                self.mail_send_finish(&request, change).await?
            }
            _ => {
                self.mail_send_from(params.as_value(), &principal_name(principal))
                    .await?
            }
        };
        RpcReply::encode_internal(response, "mail delivery could not be encoded")
    }

    pub(super) async fn mail_send_from(
        &self,
        params: &Value,
        sender: &str,
    ) -> Result<MailSendResponse> {
        let request: MailSendRequest = decode_coordination_request(
            params,
            &self.inner.secrets,
            "mail.send",
            MailSendRequest::validate,
        )?;
        let change = {
            let mut store = self.inner.store.admission().await;
            self.mail_send_locked(&mut store, sender, &request, false)?
        };
        self.mail_send_finish(&request, change).await
    }

    /// Admit one mail inside the caller's Store guard and publish its
    /// committed events, so a caller can keep that guard from an
    /// authorization read through the insert. `allow_digest_id` is true only
    /// for completion-digest delivery, whose mail id is the digest
    /// registration id by design; the public endpoint always rejects
    /// digest-bound ids.
    pub(super) fn mail_send_locked(
        &self,
        store: &mut crate::rpc_latency::StoreAdmission<'_>,
        name: &str,
        request: &MailSendRequest,
        allow_digest_id: bool,
    ) -> Result<MailSendResult> {
        let limits = self.inner.mail.limits();
        let change = if allow_digest_id {
            store.mail_send_digest_delivery(name, request, limits, now_ms())?
        } else if name == eliot_core::api::SWARM_MAIL_SENDER {
            store.mail_send_as_swarm(request, limits, now_ms())?
        } else {
            store.mail_send(
                &crate::rpc_latency::AdmissionCaller::Local(name.to_owned()),
                request,
                limits,
                now_ms(),
            )?
        };
        if change.outcome == MailSendOutcome::Fresh {
            self.publish_locked(&change.events);
        }
        Ok(change)
    }

    /// After the Store guard is released: signal progress, check the
    /// response binding and wake the recipients of a fresh mail.
    pub(super) async fn mail_send_finish(
        &self,
        request: &MailSendRequest,
        change: MailSendResult,
    ) -> Result<MailSendResponse> {
        let fresh = change.outcome == MailSendOutcome::Fresh;
        if fresh {
            self.signal_progress();
        }
        request.validate_response(&change.value)?;
        if fresh && request.wake {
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
                    store.mail_inbox(&name, &request, now_ms())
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
        request.validate_response(&response)?;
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
            .read_snapshot(move |store| store.mail_read(&name, &read, now_ms()))
            .await?;
        request.validate_response(&response)?;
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
        request.validate_response(&change.value)?;
        RpcReply::encode_internal(change.value, "mail acknowledgement could not be encoded")
    }

    pub(crate) fn resume_var_writes(&self, recovered: bool) {
        self.inner
            .store
            .resume_var_writes(&self.inner.bus, &self.inner.progress, recovered);
    }

    pub(super) async fn var_set(
        &self,
        params: RpcParams<'_, VarSetRequest>,
        principal: &Principal,
        owner_process: Option<&OwnerProcess>,
    ) -> Result<RpcReply<VarSetResponse>> {
        // New intents carry the Owner audit to the group commit. A retry
        // audits its own attempt without changing the original intent.
        let request = match params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "var.set",
                VarSetRequest::validate,
            )
        }) {
            Ok(request) => request,
            Err(error) => {
                let mutation_id = params
                    .as_value()
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| ulid::Ulid::from_string(id).is_ok());
                self.audit_unqueued_var_set(mutation_id, owner_process)
                    .await;
                return Err(error);
            }
        };
        let name = principal_name(principal);
        let mutation_id = ulid::Ulid::from_string(&request.id)
            .is_ok()
            .then(|| request.id.clone());
        let audit = owner_process.map(|process| eliot_store::VarSetAudit {
            method: "var.set".to_owned(),
            mutation_id: mutation_id.clone(),
            process: process.clone(),
        });
        let queued = self
            .inner
            .store
            .queue_var_write(&self.inner.bus, &self.inner.progress, name, request, audit)
            .await;
        // An uncertain admission may already carry this attempt's audit.
        if !matches!(&queued, Ok((_, true)))
            && !matches!(&queued, Err(error) if error.code == ErrorCode::Unknown)
        {
            self.audit_unqueued_var_set(mutation_id.as_deref(), owner_process)
                .await;
        }
        let (received, _) = queued?;
        let response = received.await.map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "variable write result was not delivered",
            )
        })??;
        if let Some(commit) = response.commit {
            // The group worker boundary is this admission's writer wait:
            // queueing until the worker acquires the writer for the group.
            crate::rpc_latency::record_admission(
                commit,
                response.writer_wait,
                response.writer_wait,
            );
        }
        RpcReply::encode_internal(response.value, "variable write could not be encoded")
    }

    /// Record a refusal or a replay separately from the original intent.
    async fn audit_unqueued_var_set(
        &self,
        mutation_id: Option<&str>,
        owner_process: Option<&OwnerProcess>,
    ) {
        let Some(process) = owner_process else {
            return;
        };
        if let Err(error) = self
            .record_ready_owner_submission("var.set", mutation_id, process)
            .await
        {
            let pid = process.pid.map(|pid| pid.to_string()).unwrap_or_default();
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "owner.submission_record_failed",
                &[
                    ("method", "var.set"),
                    ("command_id", mutation_id.unwrap_or_default()),
                    ("pid", &pid),
                    ("path", process.image_path.as_deref().unwrap_or_default()),
                ],
                Some(&error),
            );
        }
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
        request.validate_response(&response)?;
        RpcReply::encode_internal(response, "variable read could not be encoded")
    }

    async fn wake_recipients(&self, response: &MailSendResponse) {
        for delivery in &response.deliveries {
            if let Some(task) = delivery.recipient.strip_prefix("task:") {
                if let Err(error) = self.offer_task_mail(task, &delivery.delivery_id).await
                    && !matches!(
                        error.code,
                        ErrorCode::StaleTurn | ErrorCode::StaleGeneration
                    )
                {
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
        {
            let mut store = self.inner.store.admission().await;
            if let Err(error) = store.check_task_turn_dispatch(&admission) {
                store.release_unsent_task_mail(&admission)?;
                return Err(error);
            }
        }
        let result = host.dispatch_task_turn_control(&admission, action).await;
        if result.as_ref().is_err_and(|error| {
            matches!(
                error.code,
                ErrorCode::NativeNotDispatched | ErrorCode::StaleGeneration
            )
        }) {
            self.inner
                .store
                .release_unsent_task_mail(&admission)
                .await?;
        }
        result
    }

    /// Offer one bounded notice to a routed recipient through the shared
    /// Store gate. Every gate — the routing pre-check, no live
    /// plugin owner, the Store's atomic claim (mail-only busy/waiting plus
    /// pending send input), or the ordinary send admission (provider hold,
    /// drain, unknown gates, plus final mail-only busy/pending
    /// revalidation via structured kind) — skips the notice; a skipped
    /// notice never fails the admitted write. When the claimed `send` is
    /// not admitted, the claim is released. A self-requested completion
    /// already spent its cooldown at claim. Ordinary mail spends cooldown
    /// only on native presentation or definite unsuccessful settlement.
    pub(super) async fn offer_notice(&self, recipient: &str) {
        let agent = {
            let store = self.inner.store.admission().await;
            match store.get_agent(recipient) {
                Ok(Some(agent)) => agent,
                _ => return,
            }
        };
        // No standalone input while the recipient is busy or waiting.
        if !wake_enabled(&agent.profile_snapshot)
            || agent.generation < 1
            || agent.archived
            || matches!(agent.state, AgentState::Busy | AgentState::Waiting)
        {
            return;
        }
        if agent.is_terminal() {
            let _ = self.resume_completion_parent(&agent).await;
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
        let claim = {
            let mut store = self.inner.store.admission().await;
            match store.notice_claim(recipient, &notice_id, now_ms()) {
                Ok(claim) => claim,
                Err(error) if error.code == ErrorCode::HistoryGap => {
                    drop(store);
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "mail.notice_history_gap",
                        &[("recipient", recipient)],
                        Some(&error),
                    );
                    return;
                }
                Err(_) => return,
            }
        };
        let Some(mut claim) = claim else {
            return;
        };
        let has_inline = claim.inline_text.is_some();
        let text = claim
            .inline_text
            .take()
            .unwrap_or_else(|| format!("{} unread: mail.inbox, then mail.ack", claim.count));
        let mut args = json!({"text": text, "notice_kind": "mail"});
        if has_inline {
            args["inline_digest"] = json!(true);
        }
        let params = json!({
            "id": notice_id,
            "target": recipient,
            "verb": "send",
            "expected_generation": claim.generation,
            "args": args,
        });
        let submitted = match eliot_core::api::discovery::decode_params(params) {
            Ok(request) => {
                self.submit_decoded(request, &Principal::Owner, Default::default(), Some(claim))
                    .await
            }
            Err(error) => Err(error),
        };
        if submitted.is_err() {
            let _ = self.inner.store.notice_release(recipient, &notice_id).await;
        }
    }

    /// A completed child's durable mail is the new work for a closed parent.
    /// Reopen it once through ordinary resume admission, then let normal mail
    /// re-offer wake the new generation after its native stream is ready.
    async fn resume_completion_parent(&self, agent: &eliot_core::Agent) -> Result<()> {
        if crate::config::load_daemon_config(&self.inner.data_root)?.on_restart
            != crate::config::OnRestart::Continue
            || !self.inner.store.read(|snapshot| {
                snapshot.closed_completion_parent_eligible(&agent.id, agent.generation)
            })?
        {
            return Ok(());
        }
        let mut request =
            eliot_core::SubmitCommand::new(ulid::Ulid::generate().to_string(), "resume");
        request.target = Some(agent.id.clone());
        request.expected_generation = Some(agent.generation);
        let prepared = self.prepare_submission(request, &Principal::Owner).await?;
        let admission = {
            let mut store = self.inner.store.admission().await;
            self.check_command_admission_mode("resume")?;
            if !store.closed_completion_parent_eligible(&agent.id, agent.generation)? {
                return Ok(());
            }
            let admission =
                self.admit_prepared_submission(&mut store, "owner", prepared, Default::default())?;
            self.publish_locked(&admission.events);
            admission
        };
        self.schedule_admission(&admission);
        self.signal_progress();
        Ok(())
    }

    /// Re-offer a deferred wake through the authoritative Store claim.
    pub(super) async fn reoffer_mail_notice(&self, recipient: &str) {
        self.offer_notice(recipient).await;
    }
}

/// Normal notice cooldown re-page interval for the deferred mail wake driver.
const MAIL_REOFFER_INTERVAL: Duration = Duration::from_secs(2);
/// Bounded recipient page per driver tick.
const MAIL_REOFFER_PAGE: usize = 100;

/// Keep a complete paged candidate read until Store inputs or its cutoff change.
/// Live routing and claim gates are reapplied to cached recipients on each round.
#[derive(Default)]
struct MailReofferScan {
    revision: Option<i64>,
    started_at: i64,
    after: Option<String>,
    complete: bool,
    next_cooldown_at: Option<i64>,
    recipients: Vec<String>,
    replay_at: usize,
}

impl MailReofferScan {
    fn page(&mut self, store: &eliot_store::Store, now: i64) -> Result<Vec<String>> {
        let revision = store.mail_notice_revision()?;
        if self.complete
            && self.revision == Some(revision)
            && now >= self.started_at
            && self.next_cooldown_at.is_none_or(|deadline| now < deadline)
        {
            let end = (self.replay_at + MAIL_REOFFER_PAGE).min(self.recipients.len());
            let page = self.recipients[self.replay_at..end].to_vec();
            self.replay_at = if end == self.recipients.len() { 0 } else { end };
            return Ok(page);
        }
        if self.after.is_none() {
            *self = Self {
                revision: Some(revision),
                started_at: now,
                ..Self::default()
            };
        }
        // Finish the in-progress walk at its original time cutoff. Once it
        // completes, a changed revision or elapsed cooldown starts a new walk.
        let page = store.due_mail_notice_recipients(
            self.after.as_deref(),
            MAIL_REOFFER_PAGE,
            self.started_at,
        )?;
        self.recipients.extend(page.iter().cloned());
        if page.len() < MAIL_REOFFER_PAGE {
            self.next_cooldown_at = store.next_mail_notice_cooldown(self.started_at)?;
            self.complete = true;
            self.after = None;
        } else {
            self.after = page.last().cloned();
        }
        Ok(page)
    }
}

pub(crate) async fn run_mail_reoffer(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
    reporter: super::WorkerReporter,
) -> Result<()> {
    let mut ticks = interval(MAIL_REOFFER_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut scan = MailReofferScan::default();
    reporter.running("mail_reoffer");
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            _ = ticks.tick() => {}
        }
        let page = router
            .inner
            .store
            .read(|reader| scan.page(reader, now_ms()));
        match page {
            Ok(recipients) => {
                for recipient in &recipients {
                    router.reoffer_mail_notice(recipient).await;
                }
            }
            Err(error) => {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.mail_reoffer_query_failed",
                    &[],
                    Some(&error),
                );
                scan = MailReofferScan::default();
            }
        }
    }
}

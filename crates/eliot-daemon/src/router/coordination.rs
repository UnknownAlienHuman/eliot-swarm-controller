//! Addressed mail, mailbox reads and shared variables (L5.1).
//!
//! Queueing, bounds, acknowledgement and compare-and-swap live in the Store;
//! the Router only authenticates the caller, rejects known credentials in
//! payloads, publishes committed events, and fans out at most one wake
//! notice per routed recipient through the ordinary `send` path. A
//! notice carries Store-selected mail content only when the complete
//! presentation fits; otherwise it carries the unread count. Every suppression
//! gate simply skips it.

use super::{
    Principal, Router, RpcParams, RpcReply, contains_known_secret_including_keys, principal_name,
};
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::{
    AgentState, Error, Event, Result,
    api::{
        MailAckRequest, MailAckResponse, MailDelivery, MailInboxRequest, MailInboxResponse,
        MailReadRequest, MailSendRequest, MailSendResponse, VarGetRequest, VarGetResponse,
        VarListRequest, VarListResponse, VarSetRequest, VarSetResponse,
    },
};
use eliot_plugin::sync::LockExt;
use eliot_store::{MailSendOutcome, MailSendResult, OwnerProcess};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::time::Instant;
use tokio::{
    sync::{oneshot, watch},
    time::{Duration, MissedTickBehavior, interval},
};

pub(super) fn changed_var(event: &Event) -> Option<VarSetResponse> {
    if event.kind != "var.changed" {
        return None;
    }
    VarSetResponse::deserialize(&event.data).ok()
}

pub(super) struct PendingVarWrite {
    principal: String,
    request: VarSetRequest,
    audit: Option<eliot_store::VarSetAudit>,
    queued_at: Option<Instant>,
    reply: oneshot::Sender<Result<VarWriteReceipt>>,
}

struct VarWriteReceipt {
    value: VarSetResponse,
    commit: Option<(Instant, Duration)>,
    writer_wait: Duration,
}

#[derive(Default)]
pub(super) struct VarWriteQueue {
    pending: std::collections::VecDeque<PendingVarWrite>,
    active: bool,
    closed: bool,
}

struct VarWorkerGuard {
    router: Router,
    armed: bool,
}

impl Drop for VarWorkerGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut queue = self.router.inner.var_writes.lock_recover();
        queue.closed = true;
        queue.active = false;
        for write in queue.pending.drain(..) {
            let _ = write.reply.send(Err(Error::new(
                ErrorCode::Unknown,
                "variable writer ended without a result",
            )));
        }
        drop(queue);
        self.router.signal_progress();
    }
}

pub(super) fn decode_coordination_request<T>(
    params: &Value,
    secrets: &crate::router::plugin_host::SecretSet,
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
                let change = {
                    let mut store = self.inner.store.lock().await;
                    super::auth::store_as(&mut store, principal, |store, name| {
                        self.mail_send_locked(store, name, &request, false)
                    })?
                };
                self.mail_send_finish(&request, change).await?
            }
            _ => {
                self.mail_send_from(params.as_value(), &principal_name(principal))
                    .await?
            }
        };
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "mail delivery could not be encoded"))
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
            let mut store = self.inner.store.lock().await;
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
        store: &mut eliot_store::Store,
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
            store.mail_send(name, request, limits, now_ms())?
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
        // An Agent reads its own mailbox (it may omit `agent`); the owner
        // names it. The long-poll wakes on bodyless deliveries to it and the
        // page itself applies the `thread`/`reply_to` selection.
        let mailbox = match principal {
            Principal::Agent { id, .. } => Some(id.clone()),
            _ => request.agent.clone(),
        };
        let mut poll = self.long_poll(request.wait_ms);
        let mut woke = false;
        let response = loop {
            // A remote Grant may change while the call waits.
            if woke {
                let scope = serde_json::json!({ "agent": mailbox });
                self.reauthorize_remote(principal, "mail.inbox", &scope)
                    .await?;
            }
            let page = self
                .inner
                .store
                .lock()
                .await
                .mail_inbox(&name, &request, now_ms())?;
            if !page.deliveries.is_empty()
                || !poll
                    .wake(|event| {
                        event.kind == "mail.delivered"
                            && event.agent.is_some()
                            && event.agent == mailbox
                    })
                    .await?
            {
                break page;
            }
            woke = true;
        };
        request.validate_response(&response)?;
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "mail inbox could not be encoded"))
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
        let response: MailDelivery =
            self.inner
                .store
                .lock()
                .await
                .mail_read(&name, &request, now_ms())?;
        request.validate_response(&response)?;
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "mail delivery could not be encoded"))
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
            let mut store = self.inner.store.lock().await;
            let change = store.mail_ack(&name, &request, now_ms())?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        request.validate_response(&change.value)?;
        RpcReply::encode(change.value).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "mail acknowledgement could not be encoded",
            )
        })
    }

    pub(super) async fn var_set(
        &self,
        params: RpcParams<'_, VarSetRequest>,
        principal: &Principal,
        owner_process: Option<&OwnerProcess>,
    ) -> Result<RpcReply<VarSetResponse>> {
        // The write and its Owner audit share the worker's group commit, so
        // this method skips the pre-dispatch audit FIFO. Refusals that never
        // reach the worker still audit the attempt through that FIFO.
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
                self.audit_refused_var_set(mutation_id, owner_process).await;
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
        let (reply, received) = oneshot::channel();
        let refusal = {
            let mut pending = self.inner.var_writes.lock_recover();
            if pending.closed {
                Some(Error::new(
                    ErrorCode::Unavailable,
                    "variable write admission is closed",
                ))
            } else if pending.pending.len() >= eliot_store::MAX_VAR_WRITE_GROUP * 2 {
                Some(Error::new(
                    ErrorCode::Busy,
                    "variable write queue is full; nothing admitted",
                ))
            } else {
                pending.pending.push_back(PendingVarWrite {
                    principal: name,
                    request: request.clone(),
                    audit,
                    queued_at: crate::rpc_latency::observes_admission().then(Instant::now),
                    reply,
                });
                // One owned consumer for every queued group, including after
                // caller cancellation. Queue admission and worker retirement
                // share this lock.
                if !pending.active {
                    // A shutdown joiner first closes admission under this same
                    // queue lock, so an open queue can always take this guard.
                    let mut worker = self
                        .inner
                        .var_worker
                        .try_lock()
                        .expect("open variable queue has no shutdown joiner");
                    let router = self.clone();
                    pending.active = true;
                    *worker = Some(tokio::spawn(async move {
                        router.flush_var_writes().await;
                    }));
                }
                None
            }
        };
        if let Some(error) = refusal {
            // Audit outside the queue lock: the worker acquires queue after
            // store, so auditing while holding queue would invert the order.
            self.audit_refused_var_set(mutation_id.as_deref(), owner_process)
                .await;
            return Err(error);
        }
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
        request.validate_response(&response.value)?;
        RpcReply::encode(response.value)
            .map_err(|_| Error::new(ErrorCode::Internal, "variable write could not be encoded"))
    }

    /// Audit an Owner variable write that never reached the worker queue, so
    /// refused attempts keep their attempted-submission fact. A failure here
    /// is logged but never masks the refusal itself.
    async fn audit_refused_var_set(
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

    async fn flush_var_writes(&self) {
        let mut failure = VarWorkerGuard {
            router: self.clone(),
            armed: true,
        };
        loop {
            let mut store = self.inner.store.lock().await;
            let acquired_at = Instant::now();
            let pending: Vec<_> = {
                let mut queue = self.inner.var_writes.lock_recover();
                if queue.pending.is_empty() {
                    queue.active = false;
                    failure.armed = false;
                    return;
                }
                let count = queue.pending.len().min(eliot_store::MAX_VAR_WRITE_GROUP);
                queue.pending.drain(..count).collect()
            };
            let writes: Vec<_> = pending
                .iter()
                .map(|write| eliot_store::GroupedVarSet {
                    principal: write.principal.clone(),
                    request: write.request.clone(),
                    audit: write.audit.clone(),
                })
                .collect();
            let (results, commit) = if pending.iter().any(|write| write.queued_at.is_some()) {
                eliot_store::observe_commit(|| store.var_set_group(&writes, now_ms()))
            } else {
                (store.var_set_group(&writes, now_ms()), None)
            };
            // Publish all committed rows in Store order before another writer can
            // publish a later sequence, then deliver each caller's own outcome.
            // Each audit precedes its own write, matching the commit order.
            for outcome in results.iter() {
                if let Some(event) = &outcome.audit {
                    self.publish_locked(std::slice::from_ref(event));
                }
                if let Ok(change) = &outcome.result {
                    self.publish_locked(&change.events);
                }
            }
            drop(store);
            self.signal_progress();
            for (write, outcome) in pending.into_iter().zip(results) {
                let _ = write.reply.send(outcome.result.map(|change| {
                    let commit =
                        commit.filter(|_| write.queued_at.is_some() && !change.events.is_empty());
                    VarWriteReceipt {
                        value: change.value,
                        commit,
                        writer_wait: write.queued_at.map_or(Duration::ZERO, |queued| {
                            acquired_at.saturating_duration_since(queued)
                        }),
                    }
                }));
            }
        }
    }

    pub(crate) async fn finish_var_writes(&self) {
        // Concurrent shutdown callers join the same completion boundary.
        {
            let mut queue = self.inner.var_writes.lock_recover();
            queue.closed = true;
        }
        // Borrow the owned handle while joining: cancellation of a shutdown
        // caller leaves the handle here for the daemon's final barrier.
        let mut owned = self.inner.var_worker.lock().await;
        if let Some(worker) = owned.as_mut()
            && worker.await.is_err()
        {
            let mut queue = self.inner.var_writes.lock_recover();
            queue.active = false;
            for write in queue.pending.drain(..) {
                let _ = write.reply.send(Err(Error::new(
                    ErrorCode::Unknown,
                    "variable writer task ended without a result",
                )));
            }
        }
        owned.take();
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
        let page = self
            .inner
            .store
            .lock()
            .await
            .var_list(&principal_name(principal), &request)?;
        RpcReply::encode(page)
            .map_err(|_| Error::new(ErrorCode::Internal, "variable list could not be encoded"))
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
        let scope = self
            .inner
            .store
            .lock()
            .await
            .var_scope_encoded(&name, request.scope.as_deref())?;
        let mut poll = self.long_poll(request.wait_ms);
        let read = loop {
            let read = match self.inner.store.lock().await.var_get(&name, &request) {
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
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "variable read could not be encoded"))
    }

    async fn wake_recipients(&self, response: &MailSendResponse) {
        for delivery in &response.deliveries {
            self.offer_notice(&delivery.recipient).await;
        }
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
            let store = self.inner.store.lock().await;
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
            let mut store = self.inner.store.lock().await;
            match store.notice_claim(recipient, &notice_id, now_ms()) {
                Ok(claim) => claim,
                Err(_) => return,
            }
        };
        let Some(claim) = claim else {
            return;
        };
        let has_inline = claim.inline_text.is_some();
        let text = claim
            .inline_text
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
        if self
            .submit(&params, &Principal::Owner, "daemon.mail_notice")
            .await
            .is_err()
        {
            let mut store = self.inner.store.lock().await;
            let _ = store.notice_release(recipient, &notice_id);
        }
    }

    /// A completed child's durable mail is the new work for a closed parent.
    /// Reopen it once through ordinary resume admission, then let normal mail
    /// re-offer wake the new generation after its native stream is ready.
    async fn resume_completion_parent(&self, agent: &eliot_core::Agent) -> Result<()> {
        if crate::config::load_daemon_config(&self.inner.data_root)?.on_restart
            != crate::config::OnRestart::Continue
            || !self
                .inner
                .store
                .lock()
                .await
                .closed_completion_parent_eligible(&agent.id, agent.generation)?
        {
            return Ok(());
        }
        let mut request =
            eliot_core::SubmitCommand::new(ulid::Ulid::generate().to_string(), "resume");
        request.target = Some(agent.id.clone());
        request.expected_generation = Some(agent.generation);
        let prepared = self.prepare_submission(request, &Principal::Owner).await?;
        let admission = {
            let mut store = self.inner.store.lock().await;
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

    pub(super) async fn idle_event_can_reoffer_mail(
        &self,
        agent: &str,
        generation: i64,
        event: &eliot_core::Event,
    ) -> bool {
        let Some(cause) = event.cause.as_ref() else {
            return true;
        };
        // A failed read leaves the re-offer to the periodic driver.
        matches!(
            self.inner
                .store
                .lock()
                .await
                .is_notice_cause(agent, generation, &cause.command_id,),
            Ok(false)
        )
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
    reporter: crate::daemon::workers::WorkerReporter,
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
        let page = {
            let store = router.inner.store.lock().await;
            scan.page(&store, now_ms())
        };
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

use super::{
    DispatchTarget, Principal, Router, SubmissionContext, registered_method, require_owner,
};
use super::{RpcParams, RpcReply};
use crate::rpc_latency::StoreChecks as _;
use crate::rpc_latency::command_submissions::{OWNER_DECISION, OwnerDecisionBinding};
use eliot_core::ErrorCode;
use eliot_core::{
    Error, Result,
    api::{
        LIVENESS_MAIL_THREAD_PREFIX, MailMode, MailSendRequest, OwnerDecideRequest,
        OwnerDecideResponse, OwnerInboxKind, OwnerInboxRequest, OwnerInboxResponse,
        SWARM_MAIL_SENDER, discovery::decode_params,
    },
};
use eliot_plugin::sync::LockExt;
use eliot_store::{
    OwnerDecisionAdmission, OwnerInboxPage, OwnerProjection, Store, StuckStates, WorkCommitProof,
    WorkCommitRequest,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

fn decision_reply(snoozed: bool, result: Option<Value>) -> Result<RpcReply<OwnerDecideResponse>> {
    RpcReply::encode(OwnerDecideResponse { snoozed, result })
        .map_err(|_| Error::new(ErrorCode::Internal, "owner decision could not be encoded"))
}

impl Router {
    pub(super) fn confirmed_stuck(&self) -> Arc<StuckStates> {
        self.inner.confirmed_stuck.lock_recover().clone()
    }

    pub(super) async fn read_owner_projection(
        &self,
        page: Option<OwnerInboxPage>,
    ) -> Result<OwnerProjection> {
        let readers = Arc::clone(&self.inner.projection_readers);
        let confirmed = self.confirmed_stuck();
        let mut projection = tokio::task::spawn_blocking(move || {
            readers.read_with_task_routing(|store| {
                store.owner_projection_from_snapshot(super::now_ms(), &confirmed, page)
            })
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "owner projection reader failed"))??;
        for item in &mut projection.items {
            let mut removed_login = false;
            item.choices.retain(|choice| {
                if choice.method != "auth.login" {
                    return true;
                }
                let supported = choice
                    .args
                    .get("harness")
                    .and_then(Value::as_str)
                    .is_some_and(super::auth_login::supports_login);
                removed_login = removed_login || !supported;
                supported
            });
            if removed_login && item.kind == OwnerInboxKind::HarnessAuth {
                item.detail = Some("Use the harness's own sign-in to restore access.".to_owned());
            }
        }
        Ok(projection)
    }

    pub(super) async fn read_sidebar_counts(
        &self,
    ) -> Result<(std::collections::BTreeMap<OwnerInboxKind, usize>, usize)> {
        // The desktop polls this constantly: reuse the warm pooled reader
        // (prepared statements and page cache) instead of opening a fresh
        // read-only connection per call. Same snapshot projection,
        // confirmation and snooze rules as before.
        let readers = Arc::clone(&self.inner.projection_readers);
        let confirmed = self.confirmed_stuck();
        tokio::task::spawn_blocking(move || {
            readers.read_with_task_routing(|store| {
                Ok((
                    store.owner_inbox_counts_from_snapshot(super::now_ms(), &confirmed)?,
                    store.count_queued_commands()?,
                ))
            })
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "sidebar count reader failed"))?
    }

    pub(super) async fn owner_inbox(
        &self,
        params: RpcParams<'_, eliot_core::api::OwnerInboxRequest>,
        principal: &Principal,
        aged_only: bool,
    ) -> Result<RpcReply<eliot_core::api::OwnerInboxResponse>> {
        require_owner(principal)?;
        let request: OwnerInboxRequest = params.decode()?;
        let limit = request.effective_limit()?;
        let projection = self
            .read_owner_projection(Some(OwnerInboxPage {
                after: request.into_page_after(),
                aged_only,
                limit,
            }))
            .await?;
        let mut page = projection.items;
        let next = if page.len() > limit {
            page.pop();
            page.last().map(|item| item.page_cursor())
        } else {
            None
        };
        let waiting_over_24h = projection.waiting_over_24h;
        RpcReply::encode(OwnerInboxResponse {
            items: page,
            next,
            waiting_over_24h: Some(waiting_over_24h),
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "owner inbox could not be encoded"))
    }

    pub(super) async fn owner_decide(
        &self,
        params: RpcParams<'_, eliot_core::api::OwnerDecideRequest>,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<RpcReply<eliot_core::api::OwnerDecideResponse>> {
        require_owner(principal)?;
        if super::contains_known_secret_including_keys(params.as_value(), &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "owner decision contains a known credential",
            ));
        }
        let request: OwnerDecideRequest = params.decode()?;
        request.validate()?;
        let admission = self
            .inner
            .store
            .admit_owner_decision(
                &request,
                ulid::Ulid::generate().to_string(),
                &self.confirmed_stuck(),
            )
            .await?;
        let (id, mut action) = match admission {
            OwnerDecisionAdmission::Action { id, action } => (id, action),
            OwnerDecisionAdmission::Snoozed => return decision_reply(true, None),
            OwnerDecisionAdmission::Acknowledged => {
                return decision_reply(false, Some(json!({"acknowledged": true})));
            }
        };
        let method = action.method.as_str();
        if method == "task.workspace.discard" {
            let binding = OwnerDecisionBinding {
                item: request.item,
                action_id: id,
            };
            self.read_routed_task(move |s| binding.check(s)).await?;
            let step = action.args["step"]
                .as_str()
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "missing cleanup step"))?;
            self.inner
                .workspaces
                .finish_checkout(
                    step.to_owned(),
                    true,
                    self.operation_cancellation_receiver(),
                )
                .await?;
            return decision_reply(false, Some(json!({"discarded":true})));
        }
        let registered = registered_method(method);
        let read_only = registered.is_some_and(|entry| !entry.mutates)
            && matches!(
                method,
                "agent.get"
                    | "command.get"
                    | "goal.get"
                    | "launch.intent.get"
                    | "launch.queue"
                    | "task.get"
                    | "task.gate.get"
                    | "provider.holds"
                    | "settings.read"
                    | "diagnose"
            );
        if !read_only && method != "auth.login" {
            action.args["id"] = json!(id);
        }
        // Only Store-admitted choices in this list can enter the dispatcher.
        // Adding a public Owner RPC does not make it an Inbox action.
        let target = match method {
            "auth.login" => Some(DispatchTarget::InboxLogin),
            "command.submit"
                if matches!(
                    action.args["verb"].as_str(),
                    Some("approve" | "deny" | "answer" | "resume" | "stop" | "worktree.remove")
                ) =>
            {
                Some(DispatchTarget::InboxSubmit)
            }
            "task.edit" => Some(DispatchTarget::InboxTaskGoal(&action)),
            "workspace.verify_work_commit" => Some(DispatchTarget::InboxVerifyWorkCommit),
            _ if read_only
                || matches!(
                    method,
                    "command.resolve"
                        | "command.cancel"
                        | "command.settle_stopped"
                        | "turn.resolve"
                        | "task.gate.decide"
                        | "task.cancel"
                        | "task.stop"
                        | "task.resume"
                        | "provider.clear_hold"
                ) =>
            {
                registered.map(|entry| DispatchTarget::Registered(entry.handler))
            }
            _ => None,
        }
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Internal,
                "owner inbox produced an unsupported action",
            )
        })?;
        let binding = OwnerDecisionBinding {
            item: request.item,
            action_id: id,
        };
        if read_only {
            let check = binding.clone();
            self.read_routed_task(move |store| check.check(store))
                .await?;
        }
        let result = OWNER_DECISION
            .scope(
                binding,
                self.dispatch(target, &action.args, principal, context),
            )
            .await?;
        decision_reply(false, Some(result))
    }

    pub(super) async fn inbox_login(
        &self,
        params: &Value,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        let owner_pid = context.owner_process.and_then(|process| process.pid);
        if context.remote.is_some() || owner_pid.is_none() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "vendor sign-in requires a local Owner connection",
            ));
        }
        let request = decode_params(params.clone())?;
        Ok(json!(self.request_auth_login(request, true).await?))
    }

    pub(super) async fn verify_work_commit(&self, params: &Value) -> Result<Value> {
        use std::ops::ControlFlow::{Break, Continue};

        let request: WorkCommitRequest = serde_json::from_value(params.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "invalid work commit choice"))?;
        let item = OWNER_DECISION.with(|binding| binding.item.clone());
        let (request, item, work) = match self
            .read_snapshot(move |store| {
                if let Some(receipt) = store.work_commit_receipt(&request)? {
                    return Ok(Break(receipt));
                }
                let work = store.missing_work(&request, &item, super::now_ms())?;
                Ok(Continue((request, item, work)))
            })
            .await?
        {
            Continue(work) => work,
            Break(receipt) => return Ok(receipt),
        };
        crate::git_monitor::GitProbe::check_work_commit_request(&request)?;
        let (_, common) = crate::workspace_git::WorkspaceGit::new()?
            .repository_identity(&work.repo)
            .await?;
        let ref_tip = crate::git_monitor::GitProbe::new()?
            .verify_work_commit(&work, &request, &common)
            .await?;
        let proof = WorkCommitProof {
            observation_seq: request.observation_seq,
            head: work.head,
            dirty_digest: work.digest,
            retained_ref: request.retained_ref.clone(),
            ref_tip,
            commit: request.commit.clone(),
        };
        self.inner
            .store
            .settle_work_commit(&request, &item, &proof)
            .await
    }

    pub(super) async fn sweep_liveness(&self) -> Result<StuckStates> {
        let path = self.inner.data_root.join("eliot.db");
        let sweep = tokio::task::spawn_blocking(move || {
            Store::read_owner_inbox_sweep(&path, super::now_ms())
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "owner inbox sweep reader failed"))??;
        if !sweep.retired_snoozes.is_empty() {
            self.inner
                .store
                .prune_owner_inbox_snoozes(&sweep.retired_snoozes)
                .await?;
        }
        Ok(sweep.candidates)
    }

    pub(super) fn publish_liveness(
        &self,
        current: StuckStates,
        previous: &mut StuckStates,
    ) -> Arc<StuckStates> {
        let old = self.confirmed_stuck();
        let confirmed: StuckStates = current
            .iter()
            .filter(|(subject, state)| {
                previous.get(*subject) == Some(*state) || old.get(*subject) == Some(*state)
            })
            .map(|(subject, state)| (subject.clone(), state.clone()))
            .collect();
        let policy = self.secret_policy_snapshot();
        for (subject, state) in &confirmed {
            if old.get(subject) != Some(state) {
                crate::logging::record_liveness_stuck(&policy, subject, &state.reason);
            }
        }
        let confirmed = Arc::new(confirmed);
        *self.inner.confirmed_stuck.lock_recover() = Arc::clone(&confirmed);
        *previous = current;
        confirmed
    }

    pub(super) async fn notify_stuck_command_issuers(&self, confirmed: &StuckStates) {
        for (subject, state) in confirmed {
            let Some(id) = subject.strip_prefix("command:") else {
                continue;
            };
            if let Err(error) = self.notify_stuck_command(subject, id, &state.reason).await {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.liveness_note_failed",
                    &[("subject", subject.as_str())],
                    Some(&error),
                );
            }
        }
    }

    async fn notify_stuck_command(&self, subject: &str, id: &str, reason: &str) -> Result<()> {
        let (request, change) = {
            let mut store = self.inner.store.admission().await;
            let Some(command) = store.get_command(id)? else {
                return Ok(());
            };
            let Some((issuer, _)) = command
                .principal
                .strip_prefix("agent:")
                .and_then(|principal| principal.split_once(':'))
            else {
                return Ok(());
            };
            let key = Sha256::digest(format!("{reason}:{id}"))
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let thread = format!("{LIVENESS_MAIL_THREAD_PREFIX}{key}");
            if store.swarm_mail_thread_exists(&thread, issuer)?
                || !store.command_still_stuck(subject, reason, super::now_ms())?
            {
                return Ok(());
            }
            let body = self.secret_policy_snapshot().redact_text(&format!(
                "Command {id} ({}) is stuck: {reason}. Inspect with command.get (swarm cmd show {id}). The Owner inbox has the current actions.",
                command.verb,
            ));
            let request = MailSendRequest {
                wake: true,
                id: ulid::Ulid::generate().to_string(),
                to: vec![issuer.to_owned()],
                mode: MailMode::Queue,
                text: eliot_core::swarm_note(&body, SWARM_MAIL_SENDER),
                thread: Some(thread),
                reply_to_delivery: None,
            };
            let change = self.service_mail_locked(&mut store, &request)?;
            (request, change)
        };
        self.mail_send_finish(&request, change).await?;
        Ok(())
    }
}

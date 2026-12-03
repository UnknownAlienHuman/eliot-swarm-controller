use super::{Principal, Router, SubmissionContext, require_owner};
use super::{RpcParams, RpcReply};
use eliot_core::ErrorCode;
use eliot_core::{
    Error, Result,
    api::{
        LIVENESS_MAIL_THREAD_PREFIX, MailMode, MailSendRequest, OwnerDecideRequest,
        OwnerDecideResponse, OwnerInboxItemRef, OwnerInboxKind, OwnerInboxRequest,
        OwnerInboxResponse, SWARM_MAIL_SENDER, discovery::decode_params,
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

struct DecisionBinding {
    item: OwnerInboxItemRef,
    action_id: String,
}

tokio::task_local! {
    static OWNER_DECISION: DecisionBinding;
}

/// An inbox choice adds this check to the ordinary mutation while it holds the
/// Store writer. Direct calls continue to use their normal admission rules.
pub(crate) fn check_binding(store: &Store) -> Result<()> {
    OWNER_DECISION
        .try_with(|binding| {
            store.check_owner_decision(&binding.item, &binding.action_id, super::now_ms())
        })
        .unwrap_or(Ok(()))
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
        tokio::task::spawn_blocking(move || {
            readers.read(|store| {
                store.owner_projection_from_snapshot(super::now_ms(), &confirmed, page)
            })
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "owner projection reader failed"))?
    }

    pub(super) async fn read_owner_inbox_counts(
        &self,
    ) -> Result<std::collections::BTreeMap<OwnerInboxKind, usize>> {
        // The desktop polls this constantly: reuse the warm pooled reader
        // (prepared statements and page cache) instead of opening a fresh
        // read-only connection per call. Same snapshot projection,
        // confirmation and snooze rules as before.
        let readers = Arc::clone(&self.inner.projection_readers);
        let confirmed = self.confirmed_stuck();
        tokio::task::spawn_blocking(move || {
            readers
                .read(|store| store.owner_inbox_counts_from_snapshot(super::now_ms(), &confirmed))
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "owner inbox count reader failed"))?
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
        let mut visible = page;
        let waiting_over_24h = projection.waiting_over_24h;
        let data_dir = eliot_core::display_path(&self.inner.data_root.to_string_lossy());
        for item in &mut visible {
            if let Some(instructions) = item.instructions.as_mut() {
                *instructions = instructions.replace(
                    "\nswarm checkpoint restore",
                    &format!(
                        "\nswarm --data-dir {} checkpoint restore",
                        powershell_quote(&data_dir)
                    ),
                );
            }
        }
        RpcReply::encode(OwnerInboxResponse {
            items: visible,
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
        let admission = self.inner.store.lock().await.admit_owner_decision(
            &request,
            ulid::Ulid::generate().to_string(),
            super::now_ms(),
            &self.confirmed_stuck(),
        )?;
        let (id, mut action) = match admission {
            OwnerDecisionAdmission::Action { id, action } => (id, action),
            OwnerDecisionAdmission::Snoozed => {
                return RpcReply::encode(OwnerDecideResponse {
                    snoozed: true,
                    result: None,
                })
                .map_err(|_| {
                    Error::new(ErrorCode::Internal, "owner decision could not be encoded")
                });
            }
            OwnerDecisionAdmission::Acknowledged { delivery_id } => {
                return RpcReply::encode(OwnerDecideResponse {
                    snoozed: false,
                    result: Some(json!({"acknowledged": delivery_id})),
                })
                .map_err(|_| {
                    Error::new(ErrorCode::Internal, "owner decision could not be encoded")
                });
            }
        };
        let inspect_allowlisted = matches!(
            action.method.as_str(),
            "agent.get"
                | "command.get"
                | "goal.get"
                | "launch.intent.get"
                | "launch.queue"
                | "timer.get"
                | "task.get"
                | "task.gate.get"
                | "provider.holds"
                | "settings.read"
                | "diagnose"
        );
        let read_only =
            inspect_allowlisted && eliot_core::api::discovery::is_read_only(action.method.as_str());
        if !read_only && action.method != "auth.login" {
            action.args["id"] = json!(id);
        }
        let result = OWNER_DECISION
            .scope(
                DecisionBinding {
                    item: request.item,
                    action_id: id,
                },
                async {
                    if read_only {
                        {
                            let store = self.inner.store.lock().await;
                            check_binding(&store)?;
                        }
                        // Inspection choices remain useful when no correction
                        // has a safe existing mutation.
                        return self
                            .owner_inbox_inspect(action.method.as_str(), &action.args, principal)
                            .await;
                    }
                    match action.method.as_str() {
                        "auth.login" => {
                            if context.remote.is_some()
                                || context
                                    .owner_process
                                    .and_then(|process| process.pid)
                                    .is_none()
                            {
                                return Err(Error::new(
                                    ErrorCode::NotAllowed,
                                    "vendor sign-in requires a local Owner connection",
                                ));
                            }
                            let request = decode_params(action.args)?;
                            Ok(json!(self.request_auth_login(request, true).await?))
                        }
                        "command.submit"
                            if matches!(
                                action.args["verb"].as_str(),
                                Some("approve" | "deny" | "answer" | "resume" | "stop")
                            ) =>
                        {
                            self.submit_bound(&action.args, principal, context).await
                        }
                        "command.resolve" => self
                            .command_resolve(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "checkpoint.restore.release" => {
                            self.release_checkpoint_restore(&action.args, principal, false)
                                .await
                        }
                        "checkpoint.restore.abandon" => {
                            self.release_checkpoint_restore(&action.args, principal, true)
                                .await
                        }
                        "checkpoint.restore.stop" => {
                            self.stop_checkpoint_restore(&action.args, principal).await
                        }
                        "workspace.verify_work_commit" => {
                            let request = serde_json::from_value(action.args).map_err(|_| {
                                Error::new(ErrorCode::Invalid, "invalid work commit choice")
                            })?;
                            self.verify_work_commit(request).await
                        }
                        "command.cancel" => self
                            .command_cancel(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "command.settle_stopped" => self
                            .command_settle_stopped(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "turn.resolve" => self
                            .turn_resolve(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "task.budget.approve" => self
                            .task_budget_approve(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "task.gate.decide" => self
                            .task_gate_decide(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "task.edit" => self.edit_task_goal(&action, principal).await,
                        "task.cancel" => self
                            .task_cancel(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "task.stop" => self
                            .task_stop(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "task.resume" => self
                            .task_resume(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "provider.clear_hold" => self
                            .provider_clear_hold(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "artifact.reconcile" => self
                            .artifact_reconcile(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "goal.resume" => self
                            .goal_resume(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "goal.clear" => self
                            .goal_clear(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        "goal.round" => self
                            .goal_round(RpcParams::new(&action.args), principal)
                            .await
                            .map(RpcReply::into_value),
                        _ => Err(Error::new(
                            ErrorCode::Internal,
                            "owner inbox produced an unsupported action",
                        )),
                    }
                },
            )
            .await?;
        RpcReply::encode(OwnerDecideResponse {
            snoozed: false,
            result: Some(result),
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "owner decision could not be encoded"))
    }

    async fn verify_work_commit(&self, request: WorkCommitRequest) -> Result<Value> {
        let item = OWNER_DECISION.with(|binding| binding.item.clone());
        let work = {
            let store = self.inner.store.lock().await;
            if let Some(receipt) = store.work_commit_receipt(&request)? {
                return Ok(receipt);
            }
            store.missing_work(&request, &item, super::now_ms())?
        };
        let ref_tip = crate::git_monitor::GitProbe::new()?
            .verify_work_commit(&work, &request)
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
            .lock()
            .await
            .settle_work_commit(&request, &item, &proof, super::now_ms())
    }

    async fn owner_inbox_inspect(
        &self,
        method: &str,
        params: &Value,
        principal: &Principal,
    ) -> Result<Value> {
        match method {
            "agent.get" => self
                .agent_get(RpcParams::new(params), principal)
                .await
                .map(RpcReply::into_value),
            "command.get" => self
                .command_get(RpcParams::new(params), principal)
                .await
                .map(RpcReply::into_value),
            "goal.get" => self
                .goal_get(RpcParams::new(params), principal)
                .await
                .map(RpcReply::into_value),
            "launch.intent.get" => self
                .read_launch_intent(RpcParams::new(params), principal)
                .await
                .map(RpcReply::into_value),
            "launch.queue" => self
                .read_launch_queue(RpcParams::new(params), principal)
                .await
                .map(RpcReply::into_value),
            "timer.get" => self
                .timer_get(RpcParams::new(params), principal)
                .await
                .map(RpcReply::into_value),
            "task.get" => self
                .task_get(RpcParams::new(params))
                .await
                .map(RpcReply::into_value),
            "task.gate.get" => self
                .task_gate_get(RpcParams::new(params))
                .await
                .map(RpcReply::into_value),
            "provider.holds" => self
                .provider_holds(RpcParams::new(params), principal)
                .await
                .map(RpcReply::into_value),
            "settings.read" => self
                .settings_read(RpcParams::new(params), principal)
                .await
                .map(RpcReply::into_value),
            "diagnose" => self
                .diagnose(RpcParams::new(params), principal)
                .await
                .map(RpcReply::into_value),
            _ => Err(Error::new(
                ErrorCode::Internal,
                "owner inbox produced an unsupported read",
            )),
        }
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
                .lock()
                .await
                .prune_owner_inbox_snoozes(&sweep.retired_snoozes, super::now_ms())?;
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
            let mut store = self.inner.store.lock().await;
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
            let change = self.mail_send_locked(&mut store, SWARM_MAIL_SENDER, &request, false)?;
            (request, change)
        };
        self.mail_send_finish(&request, change).await?;
        Ok(())
    }
}

fn powershell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

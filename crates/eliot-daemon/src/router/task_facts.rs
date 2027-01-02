use super::*;

impl Router {
    pub(super) async fn task_fact(
        &self,
        params: RpcParams<'_, eliot_core::TaskFactRequest>,
        principal: &Principal,
        method: &str,
    ) -> Result<RpcReply<eliot_core::TaskFactReceipt>> {
        use eliot_core::TaskFactKind;

        let Principal::Attempt(scope, credential_digest) = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task submission requires an Attempt",
            ));
        };
        let kind = match method {
            "task.done" => TaskFactKind::Done,
            "task.note" => TaskFactKind::Note,
            "task.blocked" => TaskFactKind::Blocked,
            _ => {
                return Err(Error::new(
                    ErrorCode::Internal,
                    "invalid Task submission method",
                ));
            }
        };
        let request = params.decode()?;
        request.validate(kind)?;
        if self
            .secret_policy_snapshot()
            .contains_payload_secret(params.as_value())
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task submission contains a credential",
            ));
        }
        // Inspect Git outside the writer. A receipt committed during IO
        // still takes precedence over this observation. A transient Git
        // outage must not refuse the submission: every retry mints a new
        // id, so refusing respawns an immediately-due duplicate of the
        // same unchanged result and the dispatcher re-observes it in a
        // hot loop. Admit instead; the single dispatch-time observation
        // retries on its deadline and settles once.
        let committed_diff = if kind == TaskFactKind::Done {
            self.check_committed_diff(scope, credential_digest, &request)
                .await
                .or_else(|error| {
                    if error.code.is_transient() {
                        Ok(())
                    } else {
                        Err(error)
                    }
                })
        } else {
            Ok(())
        };
        let mut store = self.inner.store.admission().await;
        let change = crate::rpc_latency::measure_admission(|| {
            store.write(|s, now| {
                s.submit_task_fact(
                    scope,
                    credential_digest,
                    kind,
                    &request,
                    committed_diff,
                    now,
                )
            })
        })?;
        self.publish_locked(&change.events);
        drop(store);
        if let Some(stop) = change.value.stop {
            let reason = match stop {
                eliot_core::TaskStopCallbackResponse::Block { reason } => reason,
                eliot_core::TaskStopCallbackResponse::Continue => {
                    "Required documents still unread; Task sent for independent analysis.".into()
                }
            };
            return Err(Error::new(ErrorCode::Invalid, reason));
        }
        RpcReply::encode_internal(change.value, "Task submission receipt could not be encoded")
    }

    async fn check_committed_diff(
        &self,
        scope: &eliot_core::CommandScope,
        credential_digest: &str,
        request: &eliot_core::TaskFactRequest,
    ) -> Result<()> {
        use eliot_core::api::TaskKind;

        let (input, rework, kind) = {
            let store = self.inner.store.readers().snapshot()?;
            // A replay can outlive its worktree.
            if store
                .task_fact_replay_scope(credential_digest, "task.done", request)?
                .is_some()
            {
                return Ok(());
            }
            let kind = store.task_definition(&scope.task)?.0.kind;
            let (input, rework) = store.task_submission_workspace(scope)?;
            (input, rework, kind)
        };
        let workspaces = &self.inner.workspaces;
        let tracked_dirty = match kind {
            TaskKind::Report => {
                let (_, state) = workspaces.task_result_checkout(scope, &input).await?;
                state.tracked_dirty
            }
            TaskKind::Change => {
                let workspace = workspaces
                    .inspect_task_workspace_result(scope, &input, rework.as_ref())
                    .await?;
                if !workspace.tracked_dirty && !request.no_change && workspace.paths.is_empty() {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        format!(
                            "No committed diff against the required base {}. Commit the changes in this worktree and submit task.done again.",
                            workspace.base
                        ),
                    ));
                }
                workspace.tracked_dirty
            }
        };
        if tracked_dirty {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Commit the changes in this worktree and submit task.done again.",
            ));
        }
        Ok(())
    }

    /// One native Stop execution of the current executor. The hook command
    /// minted `request.id` once per execution and reuses it on retry; the Store
    /// retains the decision by that key and digest. Anything late, stale or
    /// unavailable continues the native turn.
    pub(super) async fn task_stop_callback(
        &self,
        params: RpcParams<'_, eliot_core::TaskStopCallbackRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::TaskStopCallbackResponse>> {
        use eliot_core::TaskStopCallbackResponse as Reply;

        let Principal::Attempt(scope, credential) = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task Stop callback requires an Attempt",
            ));
        };
        let request = params.decode()?;
        request.validate()?;
        let encode = |reply: Reply| {
            RpcReply::encode_internal(reply, "Task Stop callback reply could not be encoded")
        };

        let expected = crate::common::task_stop_secret(&self.inner.owner_token, scope)?;
        if !crate::common::secure_eq(&expected, &request.stop_secret) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Invalid Task stop hook secret",
            ));
        }
        let mut store = self.inner.store.admission().await;
        if request.deadline_ms <= now_ms() {
            return encode(Reply::Continue);
        }
        let change = store.write(|s, now| {
            s.submit_task_fact(
                scope,
                credential,
                eliot_core::TaskFactKind::Stop {
                    session: &request.session_id,
                    turn: &request.turn_id,
                    deadline_ms: request.deadline_ms,
                },
                &eliot_core::TaskFactRequest {
                    id: request.id,
                    rev: Some(scope.rev),
                    text: None,
                    no_change: false,
                },
                Ok(()),
                now,
            )
        });
        let change = match change {
            Err(e)
                if matches!(
                    e.code,
                    ErrorCode::StaleGeneration | ErrorCode::StaleRevision
                ) =>
            {
                return encode(Reply::Continue);
            }
            result => result?,
        };
        self.publish_locked(&change.events);
        encode(
            change
                .value
                .stop
                .filter(|_| now_ms() < request.deadline_ms)
                .unwrap_or(Reply::Continue),
        )
    }
}

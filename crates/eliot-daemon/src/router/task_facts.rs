use super::*;

/// The Workspace already proves ancestry for an outstanding merge. Check the
/// same frozen range for ordinary submissions, including after an edit.
pub(super) async fn task_base_finding(
    input: &WorkspacePreparationInput,
    commit: &str,
    rework: Option<&eliot_store::TaskIntegrationRework>,
    rework_complete: bool,
) -> Result<Option<String>> {
    let base = &input.base_oid;
    let contains_base = if rework.is_some() {
        rework_complete
    } else {
        let ancestry = crate::git_monitor::GitProbe::new()?
            .workspace_command(
                std::path::Path::new(&input.worktree_path),
                &["merge-base", "--is-ancestor", base, commit],
                None,
            )
            .await?;
        match ancestry.code {
            0 => true,
            1 => false,
            _ => {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "Git could not verify the Task result base",
                ));
            }
        }
    };
    Ok((!contains_base)
        .then(|| format!("Merge exactly {base} into this branch and submit task.done again.")))
}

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
            store.submit_task_fact(
                scope,
                credential_digest,
                kind,
                &request,
                committed_diff,
                now_ms(),
            )
        })?;
        self.publish_locked(&change.events);
        drop(store);
        RpcReply::encode_internal(change.value, "Task submission receipt could not be encoded")
    }

    async fn check_committed_diff(
        &self,
        scope: &eliot_core::CommandScope,
        credential_digest: &str,
        request: &eliot_core::TaskFactRequest,
    ) -> Result<()> {
        use eliot_core::{AttemptRole, api::TaskKind};

        let (input, rework, require_diff, require_clean) = {
            let store = self.inner.store.readers().snapshot()?;
            // A replay can outlive its worktree.
            if store
                .task_fact_replay_scope(credential_digest, "task.done", request)?
                .is_some()
            {
                return Ok(());
            }
            let task_kind = store.task_definition(&scope.task)?.0.kind;
            let require_diff = !request.no_change && task_kind == TaskKind::Change;
            // A dirty worktree is refused here, as the answer to task.done,
            // for change and no_change alike. Only .swarm/task.md, which Swarm
            // writes itself, does not count.
            let require_clean = task_kind == TaskKind::Change;
            let (input, rework) = store.task_submission_workspace(scope)?;
            (input, rework, require_diff, require_clean)
        };
        let workspace = self
            .inner
            .workspaces
            .inspect_task_workspace_result(
                scope,
                AttemptRole::Executor,
                &input,
                require_clean,
                rework.as_ref(),
            )
            .await?;
        if workspace.tracked_dirty {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Commit the changes in this worktree and submit task.done again.",
            ));
        }
        if require_clean
            && let Some(detail) = task_base_finding(
                &input,
                &workspace.commit,
                rework.as_ref(),
                workspace.rework_complete,
            )
            .await?
        {
            return Err(Error::new(ErrorCode::Invalid, detail));
        }
        if require_diff && workspace.paths.is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!(
                    "No committed diff against the required base {}. Commit the changes in this worktree and submit task.done again.",
                    input.base_oid
                ),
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
        use eliot_store::TaskStopDecision;

        let Principal::Attempt(scope, _) = principal else {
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
        // The Attempt credential also reaches agent tools. Only the Runtime's
        // native Stop hook holds the secret its start issued, so an executor
        // cannot decide, or use up, its own Stop gate.
        let (runtime, native_scope) = {
            let store = self.inner.store.readers().snapshot()?;
            let Some(runtime) = store.task_source_runtime(scope)? else {
                return encode(Reply::Continue);
            };
            let expected = crate::common::task_stop_secret(&self.inner.owner_token, &runtime)?;
            if !crate::common::secure_eq(&expected, &request.stop_secret) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Task Stop callback requires this Runtime's Stop hook secret",
                ));
            }
            let native_scope = store
                .task_runtime_intent(&runtime)?
                .and_then(|intent| intent.native_scope);
            (runtime, native_scope)
        };
        // The native reply budget bounds the whole decision, including F.
        let remaining_ms = request.deadline_ms.saturating_sub(now_ms());
        let Some(remaining) = u64::try_from(remaining_ms)
            .ok()
            .filter(|remaining| (1..=2_000).contains(remaining))
        else {
            return encode(Reply::Continue);
        };
        let live_until = tokio::time::Instant::now() + Duration::from_millis(remaining);
        let Some(native_scope) = native_scope else {
            return encode(Reply::Continue);
        };
        let callback = eliot_store::TaskStopCallback {
            runtime,
            scope: scope.clone(),
            session: eliot_core::TaskNativeSession {
                native_scope,
                native_ref: request.session_id.clone(),
            },
            turn_id: request.turn_id.clone(),
            invocation_id: request.id.clone(),
            deadline_ms: request.deadline_ms,
        };
        let without_capture = {
            let change = self
                .inner
                .store
                .decide_task_stop_without_capture(&callback, live_until.into_std())
                .await?;
            if let Some(change) = change.as_ref().filter(|change| !change.events.is_empty()) {
                self.publish_locked(&change.events);
            }
            change.map(|change| change.value)
        };
        let decision = if let Some(decision) = without_capture {
            decision
        } else {
            let capture = plugin_host::task_turn_capture(
                &self.inner.projection_readers,
                &self.inner.data_root,
                &callback.runtime,
                scope,
                &callback.turn_id,
                live_until,
            )
            .await;

            let change = self
                .inner
                .store
                .decide_task_stop_callback(&callback, live_until.into_std(), capture.as_ref())
                .await?;
            self.publish_locked(&change.events);
            change.value
        };
        encode(match decision {
            TaskStopDecision::Continue => Reply::Continue,
            TaskStopDecision::Block {
                check_run_id,
                correction,
            } => Reply::Block {
                reason: format!(
                    "Swarm: a required check failed on this work. Address these findings before stopping.
{}",
                    eliot_core::bound_chars(&correction, 4096)
                ),
                check_run_id,
            },
        })
    }
}

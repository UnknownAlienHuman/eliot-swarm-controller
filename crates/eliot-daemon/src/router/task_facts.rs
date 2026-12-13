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
        let policy = self.secret_policy_snapshot();
        if policy.contains_text(&request.id)
            || request
                .text
                .as_deref()
                .is_some_and(|text| policy.contains_native_secret(text))
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task submission contains a credential",
            ));
        }
        let mut store = self.inner.store.lock().await;
        let change = crate::rpc_latency::measure_admission(|| {
            store.submit_task_fact(scope, credential_digest, kind, &request, now_ms())
        })?;
        self.publish_locked(&change.events);
        drop(store);
        RpcReply::encode_internal(change.value, "Task submission receipt could not be encoded")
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
            let store = self.inner.store.lock().await;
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
            let mut store = self.inner.store.lock().await;
            let change =
                store.decide_task_stop_without_capture(&callback, live_until.into_std())?;
            if let Some(change) = change.as_ref().filter(|change| !change.events.is_empty()) {
                self.publish_locked(&change.events);
            }
            change.map(|change| change.value)
        };
        let decision = if let Some(decision) = without_capture {
            decision
        } else {
            let capture = plugin_host::task_turn_capture(
                &self.inner.store,
                Some(&self.inner.data_root),
                &callback.runtime,
                scope,
                &callback.turn_id,
                live_until,
            )
            .await;
            let mut store = self.inner.store.lock().await;
            let change = store.decide_task_stop_callback(
                &callback,
                live_until.into_std(),
                capture.as_ref(),
            )?;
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

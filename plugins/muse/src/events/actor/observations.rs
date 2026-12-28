use super::*;

impl EventProcessor {
    async fn complete_message(&mut self, turn_id: &str, item_id: &str, text: &str) -> Result<()> {
        if item_id.trim().is_empty() {
            return self
                .record_gap("Muse agentMessage omitted its item id")
                .await;
        }
        let text = SecretPolicy::new(self.secrets.iter().cloned()).redact_text(text);
        let mut data = json!({
            "turn_id": turn_id,
            "text": text,
        });
        if let Some(command_id) = self.status.active_command_id.as_deref() {
            data["command_id"] = json!(command_id);
        }
        let native_id = event_id(
            self.status.session_id.as_deref().unwrap_or_default(),
            turn_id,
            item_id,
            "message.completed",
        )?;
        if self.task.is_some() {
            // Preserve the same final text and exact item identity used by the
            // ordinary stream, with the Task journal as its source of record.
            if self.messages.acknowledged.contains(&native_id) || text.trim().is_empty() {
                return Ok(());
            }
            if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
                return self
                    .record_coverage_gap("Muse Task message exceeds the event bound", &["message"])
                    .await;
            }
            self.commit_event("message.completed", native_id.clone(), data)
                .await?;
            self.messages.acknowledged.insert(native_id);
            self.messages.final_text = Some(text);
            return Ok(());
        }
        let (mut source, messages) = self.stream_source_and_messages();
        messages.complete(&mut source, native_id, text, data).await
    }

    pub(super) async fn flush_observed_messages(&mut self, turn: &str) -> Result<()> {
        self.messages.awaiting_bytes = 0;
        for (id, text) in std::mem::take(&mut self.messages.awaiting_model) {
            self.complete_message(turn, &id, &text).await?;
        }
        Ok(())
    }

    pub(super) async fn observe_provider_model(&mut self, params: &Value) -> Result<()> {
        let Some(signal) = model::signal(params) else {
            return Ok(());
        };
        if Some(signal.subscription_id) != self.provider_subscription
            || Some(signal.session_id) != self.status.session_id.as_deref()
            || Some(signal.turn_id) != self.status.active_turn_id.as_deref()
            || self.status.model_mismatch.is_some()
        {
            return Ok(());
        }
        let actual = match signal.fact {
            model::Fact::ForegroundTask(task) => {
                self.turn_model.tasks.insert(task.to_owned());
                return Ok(());
            }
            model::Fact::TaskEnded(task) => {
                self.turn_model.tasks.remove(task);
                return Ok(());
            }
            model::Fact::Response { task, model } if self.turn_model.tasks.contains(task) => model,
            model::Fact::Response { .. } => return Ok(()),
        };
        if self.task.is_some() {
            // Provider records use a subscription envelope, outside the usual
            // native item progress path. The terminal carries any mismatch.
            self.progress.pulse(
                Some(self.host.clone()),
                signal.turn_id,
                &self.credential,
                self.status
                    .task_input_scope
                    .as_ref()
                    .map(|scope| json!(scope)),
            );
        }
        let native_id = event_id(
            signal.session_id,
            signal.turn_id,
            signal.record_id,
            "turn.model_observed",
        )?;
        let model = model_disposition(
            self.turn_model
                .expected
                .as_deref()
                .map(model::observed_model),
            actual.map(model::observed_model),
        );
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        match model {
            ModelDisposition::Unverified => {
                self.status.provider_model_turn = None;
                self.commit_event(
                    "turn.model_observed",
                    native_id,
                    json!({
                        "turn_id": signal.turn_id,
                        "model_unverified_reason": eliot_core::PROVIDER_MODEL_UNNAMED,
                    }),
                )
                .await?;
            }
            ModelDisposition::Verified(reported) => {
                let model = policy.redact_bounded(reported, 256);
                self.commit_event(
                    "turn.model_observed",
                    native_id,
                    json!({ "turn_id": signal.turn_id, "model": model }),
                )
                .await?;
                self.status.provider_model_turn = Some(signal.turn_id.to_owned());
            }
            ModelDisposition::Contain {
                requested,
                reported,
            } => {
                let mismatch = eliot_core::ProviderModelMismatch {
                    requested_model: policy.redact_bounded(requested, 256),
                    reported_model: policy.redact_bounded(reported, 256),
                    revision: self
                        .model_hold_settings_path
                        .as_deref()
                        .and_then(crate::install::model_hold_revision_for_path),
                };
                self.status.model_mismatch = Some((signal.turn_id.to_owned(), mismatch.reason()));
                self.status.provider_model_turn = None;
                self.messages = TurnMessages::default();

                // The exact native cancel must be able to reach Muse even
                // while the daemon cannot acknowledge the model hold.
                let native = self.native.clone();
                let deadline = cancellation_deadline();
                let cancel =
                    cancel_exact_turn(&native, signal.session_id, signal.turn_id, deadline);
                tokio::pin!(cancel);
                let (committed, proof) = {
                    let commit = self.commit_event(
                        "turn.model_observed",
                        native_id,
                        json!({ "turn_id": signal.turn_id, "model_mismatch": mismatch }),
                    );
                    tokio::pin!(commit);
                    tokio::select! {
                        biased;
                        proof = &mut cancel => (commit.await, Some(proof)),
                        committed = &mut commit => (committed, None),
                    }
                };
                let proof = match proof {
                    Some(proof) => proof,
                    None => self.inbox.await_reply(cancel).await,
                };
                self.status.turn_stop_at = Some(stop_after_cancel(deadline, proof));
                return committed;
            }
        }
        self.flush_observed_messages(signal.turn_id).await
    }

    /// Fold session cumulative counters and estimated cost from one
    /// `session/tokenUsage` event into the session snapshot. Separately
    /// aggregate deduplicated model completions that identify this exact turn.
    pub(super) async fn observe_session_token_usage(&mut self, params: Value) -> Result<()> {
        let notification: NativeSessionTokenUsageNotification = serde_json::from_value(params)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Muse session/tokenUsage did not match the 1.4 schema",
                )
            })?;
        self.check_session_signal(&notification.session_id)?;
        if let Some(turn_id) = notification.turn_id.as_deref()
            && notification
                .view_cursor
                .as_deref()
                .is_some_and(|cursor| !cursor.trim().is_empty())
            && let Some(sample) = notification.usage.as_ref().and_then(turn_usage_from_native)
            && let Some(usage) = if self.status.active_turn_id.as_deref() == Some(turn_id) {
                Some(&mut self.turn_completion_usage)
            } else if self.pending_send.as_ref().is_some_and(|send| {
                send.binding
                    .turn_id
                    .as_deref()
                    .is_none_or(|id| id == turn_id)
            }) {
                // A pre-ack sample carries only turnId. Hold its native
                // identity until the acknowledgement can prove the join.
                Some(&mut self.pending_completion_usage)
            } else {
                None
            }
        {
            match usage.as_mut() {
                Some((id, total)) if id == turn_id => {
                    let add = |previous: Option<i64>, next: Option<i64>| {
                        previous.zip(next).and_then(|(a, b)| a.checked_add(b))
                    };
                    total.input_tokens = add(total.input_tokens, sample.input_tokens);
                    total.output_tokens = add(total.output_tokens, sample.output_tokens);
                    total.reasoning_tokens = add(total.reasoning_tokens, sample.reasoning_tokens);
                    total.cache_read_tokens =
                        add(total.cache_read_tokens, sample.cache_read_tokens);
                    total.cache_write_tokens =
                        add(total.cache_write_tokens, sample.cache_write_tokens);
                }
                _ => *usage = Some((turn_id.to_owned(), sample)),
            }
        }
        let Some(merged) =
            session_usage_from_token_usage(&notification, self.session_usage.as_ref())
        else {
            return Ok(());
        };
        self.sample_session_usage(merged).await;
        Ok(())
    }

    /// Fold one `session/contextUsage` event into the retained session
    /// snapshot: counted-once
    /// context occupancy and the effective window size, with `observed_at`
    /// captured at acceptance. Each notification replaces both context
    /// fields. Unchanged merges commit nothing, so identical adoptions never
    /// churn the readback.
    pub(super) async fn observe_session_context_usage(&mut self, params: Value) -> Result<()> {
        let notification: NativeSessionContextUsageNotification = serde_json::from_value(params)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Muse session/contextUsage did not match the 1.4 schema",
                )
            })?;
        self.check_session_signal(&notification.session_id)?;
        let Some(merged) =
            session_usage_from_context_usage(&notification, self.session_usage.as_ref())
        else {
            return Ok(());
        };
        self.sample_session_usage(merged).await;
        Ok(())
    }

    /// The notification names the owned native session; anything else is a
    /// foreign session and gaps the source instead of merging its counters.
    fn check_session_signal(&self, session_id: &str) -> Result<()> {
        if self.status.session_id.as_deref() != Some(session_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse session signal named another native session",
            ));
        }
        Ok(())
    }

    async fn sample_session_usage(&mut self, usage: SessionUsage) {
        let turn = self.status.active_turn_id.clone();
        if self.session_usage.as_ref() == Some(&usage) && self.session_usage_turn == turn {
            return;
        }
        self.session_usage = Some(usage.clone());
        self.session_usage_turn = turn.clone();
        if self.task.is_some() {
            return;
        }
        let _ = self
            .stream_source()
            .report_session_usage_sample(usage, turn.as_deref())
            .await;
    }

    pub(super) async fn commit_turn_session_usage(&mut self, turn: &str) -> Result<()> {
        if self.session_usage_turn.as_deref() != Some(turn) {
            return Ok(());
        }
        self.session_usage_turn = None;
        let Some(usage) = self.session_usage.clone() else {
            return Ok(());
        };
        let session_id = self.status.session_id.as_deref().unwrap_or_default();
        let native_id = event_id(session_id, turn, "terminal", "session.usage")?;
        self.commit_event(
            "session.usage",
            native_id,
            json!({"usage": usage, "boundary_turn_id": turn}),
        )
        .await
    }
}

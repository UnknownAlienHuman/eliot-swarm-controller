use super::*;

fn buffered_frame_turn_id(frame: &BufferedNativeFrame) -> Option<&str> {
    let params = match frame {
        BufferedNativeFrame::Notification { params, .. }
        | BufferedNativeFrame::Request { params, .. } => params,
    };
    native_notification_turn_id(params)
}

impl EventProcessor {
    pub(super) fn expect_turn_start(&mut self, send: SendAssociation) -> Result<()> {
        let binding = &send.binding;
        if !self.status.ready
            || self.status.session_id.is_none()
            || self.status.active_command_id.is_some()
            || self.pending_send.is_some()
            || binding.command_id.trim().is_empty()
            || binding.native_command_id.trim().is_empty()
            || self
                .uncertain_native_starts
                .contains(&binding.native_command_id)
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse could not fence the exact native turn/start before dispatch",
            ));
        }
        self.pending_send = Some(send);
        Ok(())
    }

    pub(super) fn pending_command(&self, id: &str) -> bool {
        self.pending_send
            .as_ref()
            .is_some_and(|send| send.binding.native_command_id == id)
    }

    pub(super) async fn reject_turn_start(&mut self, native_command_id: &str) -> Result<()> {
        if !self.pending_command(native_command_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse rejection names another input",
            ));
        }
        self.pending_send = None;
        self.pending_completion_usage = None;
        let (found, turn_id) = self.discard_buffered_native_start(native_command_id);
        if found {
            self.uncertain_native_starts
                .insert(native_command_id.to_owned());
            if let Some(turn_id) = turn_id {
                self.uncertain_native_turns.insert(turn_id);
            }
            self.record_gap(
                "Muse emitted the exact turn/start after proving it was not dispatched",
            )
            .await?;
        }
        Ok(())
    }

    pub(super) async fn unknown_turn_start(&mut self, native_command_id: &str) -> Result<()> {
        if !self.pending_command(native_command_id) {
            return Ok(());
        }
        self.pending_send = None;
        self.status.send_queued = false;
        self.uncertain_native_starts
            .insert(native_command_id.to_owned());
        self.pending_completion_usage = None;
        let (found, turn_id) = self.discard_buffered_native_start(native_command_id);
        if found {
            if let Some(turn_id) = turn_id {
                self.uncertain_native_turns.insert(turn_id);
            }
            self.record_gap(
                "Muse turn/start result is unknown; buffered native facts were discarded",
            )
            .await?;
        }
        Ok(())
    }

    fn discard_buffered_native_start(&mut self, native_command_id: &str) -> (bool, Option<String>) {
        let turn_id = self.buffer.iter().find_map(|buffered| {
            let BufferedNativeFrame::Notification { method, params } = buffered else {
                return None;
            };
            (method == "turn/started"
                && params.get("commandId").and_then(Value::as_str) == Some(native_command_id))
            .then(|| {
                params
                    .get("turnId")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .flatten()
        });
        let matches_start = |buffered: &BufferedNativeFrame| {
            matches!(buffered,
                BufferedNativeFrame::Notification { method, params }
                    if method == "turn/started"
                        && params.get("commandId").and_then(Value::as_str)
                            == Some(native_command_id))
        };
        if !self.buffer.iter().any(matches_start) {
            return (false, None);
        }
        self.buffer.retain(|buffered| {
            let turn_matches = turn_id
                .as_deref()
                .is_some_and(|turn_id| buffered_frame_turn_id(buffered) == Some(turn_id));
            !matches_start(buffered) && !turn_matches
        });
        (true, turn_id)
    }

    pub(super) async fn accept_send_association(
        &mut self,
        native_command_id: &str,
        turn_id: Option<String>,
        queued: bool,
    ) -> Result<Option<String>> {
        // A live turn/started may have won the race with a view read.
        if !self.pending_command(native_command_id) {
            return self
                .status
                .input
                .as_ref()
                .filter(|input| {
                    input.native_command_id == native_command_id
                        && input.turn_id.is_some()
                        && input.turn_id == turn_id
                })
                .map(|input| input.turn_id.clone())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Muse receipt names another input",
                    )
                });
        }
        let send = self.pending_send.as_mut().expect("pending command checked");
        if send.binding.turn_id.is_some() && send.binding.turn_id != turn_id {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse readback differs from its queued turn",
            ));
        }
        send.binding.turn_id = turn_id;
        let mut binding = send.binding.clone();
        // A queued ACK is not evidence that this turn started.
        binding.turn_id = None;
        self.status.input = Some(binding);
        if queued || self.status.active_turn_id.is_some() || send.binding.turn_id.is_none() {
            self.status.send_queued = true;
            self.associate_queued_turn().await?;
        } else {
            self.associate_turn().await?;
        }
        Ok(self
            .status
            .input
            .as_ref()
            .and_then(|input| input.turn_id.clone()))
    }

    pub(super) async fn associate_queued_turn(&mut self) -> Result<()> {
        if !self.status.send_queued || self.status.active_turn_id.is_some() || self.writes_blocked {
            return Ok(());
        }
        let Some(send) = self.pending_send.as_mut() else {
            return Ok(());
        };
        let started = self.buffer.iter().find_map(|frame| {
            let BufferedNativeFrame::Notification { method, params } = frame else {
                return None;
            };
            if method != "turn/started" {
                return None;
            }
            let fact: NativeTurnStartedNotification =
                serde_json::from_value(params.clone()).ok()?;
            (fact.command_id == send.binding.native_command_id
                && self.status.session_id.as_ref() == Some(&fact.session_id)
                && !fact.turn_id.trim().is_empty()
                && send
                    .binding
                    .turn_id
                    .as_ref()
                    .is_none_or(|id| id == &fact.turn_id))
            .then_some(fact.turn_id)
        });
        if let Some(turn_id) = started {
            send.binding.turn_id = Some(turn_id);
            self.associate_turn().await?;
        }
        Ok(())
    }

    async fn associate_turn(&mut self) -> Result<()> {
        let SendAssociation {
            binding,
            context,
            effort,
            corrections,
        } = self
            .pending_send
            .take()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Muse has no pending input"))?;
        let InputBinding {
            command_id,
            native_command_id,
            input_scope,
            turn_id,
            ..
        } = binding;
        let turn_id = turn_id
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Muse input has no turn"))?;
        if !self.status.ready
            || self.status.session_id.is_none()
            || command_id.trim().is_empty()
            || native_command_id.trim().is_empty()
            || turn_id.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Muse turn association requires a ready exact session and turn",
            ));
        }
        if self.status.active_turn_id.is_some() {
            return Err(Error::new(
                ErrorCode::Busy,
                "Muse already has an associated active turn",
            ));
        }
        if self.writes_blocked {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse event source acknowledgement is unresolved",
            ));
        }
        self.status.active_command_id = Some(command_id.clone());
        self.status.active_turn_id = Some(turn_id.clone());
        self.active_native_command_id = Some(native_command_id.clone());
        self.turn_completion_usage = self
            .pending_completion_usage
            .take()
            .filter(|(sample_turn_id, _)| sample_turn_id == &turn_id);
        let session_id = self.status.session_id.as_deref().unwrap_or_default();
        let native_id = event_id(session_id, &turn_id, &turn_id, "turn.started")?;
        let mut data = json!({"command_id": command_id, "turn_id": turn_id});
        // Report the effort the native turn request actually carried, so the
        // Store readback shows the resolved value instead of the overlay's
        // absent override. Omitted when unknown: nothing is invented.
        if let Some(effort) = effort.as_deref().filter(|effort| !effort.trim().is_empty()) {
            data["effort"] = json!(effort);
        }
        self.reset_turn_model();
        if let Some(source) = &self.task {
            source.start_turn_clock()?;
            self.task_steers.clear();
        }
        self.status.task_input_scope = input_scope;
        if !context.is_empty() {
            data["context_outcomes"] = json!(next_input_outcomes(&context, &command_id));
        }
        if let Some(input) = corrections {
            let source = self.task.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::ScopeMismatch,
                    "Muse correction has no Task event source",
                )
            })?;
            let scope = self.status.task_input_scope.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse correction input has no exact Attempt scope",
                )
            })?;
            source
                .retain_turn_correction(scope, native_id, data, &input)
                .await?;
        } else {
            self.commit_event("turn.started", native_id, data).await?;
        }
        self.status.send_queued = false;
        if let Some(input) = &mut self.status.input {
            input.turn_id = Some(turn_id.clone());
        }
        self.observed_turn_starts.insert(turn_id);
        self.messages = TurnMessages::default();
        self.flush_buffer().await?;
        self.apply_stashed_entries().await?;
        Ok(())
    }

    pub(super) async fn start_native_turn(
        &mut self,
        session_id: String,
        turn_id: String,
        native_command_id: Option<String>,
        trigger: &'static str,
    ) -> Result<()> {
        if !self.status.ready
            || self.status.active_turn_id.is_some()
            || native_command_id
                .as_deref()
                .is_some_and(|id| id.trim().is_empty())
            || turn_id.trim().is_empty()
        {
            return self
                .record_gap("Muse native turn/start did not prove one exact idle-session turn")
                .await;
        }
        self.status.active_command_id = None;
        self.status.active_turn_id = Some(turn_id.clone());
        self.active_native_command_id = native_command_id;
        self.turn_completion_usage = None;
        self.reset_turn_model();
        let native_id = event_id(&session_id, &turn_id, &turn_id, "turn.started")?;
        let cancel = if let Some(source) = &self.task {
            // Muse may drain a steer only after the target turn ends. Its
            // turn/started names the steer command, not another Task SEND.
            // Keep the input receipt and its revision intact for readback.
            if self.writes_blocked
                || !self
                    .active_native_command_id
                    .as_ref()
                    .is_some_and(|id| self.task_steers.remove(id))
            {
                self.cancel_native_wake(&session_id, &turn_id).await;
                return self
                    .record_gap("Muse started a native turn without Task input authority")
                    .await;
            }
            source.start_turn_clock()?;
            self.commit_event(
                "turn.started",
                native_id,
                json!({"turn_id": turn_id, "native_trigger": trigger}),
            )
            .await?;
            false
        } else {
            self.stream_source()
                .commit_native_wake(native_id, &turn_id, trigger)
                .await?
                .is_some()
        };
        self.observed_turn_starts.insert(turn_id.clone());
        self.messages = TurnMessages::default();
        if cancel {
            self.cancel_native_wake(&session_id, &turn_id).await;
            return Ok(());
        }
        self.apply_stashed_entries().await?;
        Ok(())
    }

    async fn cancel_native_wake(&mut self, session: &str, turn: &str) {
        let deadline = cancellation_deadline();
        let proof = self
            .inbox
            .await_reply(cancel_exact_turn(&self.native, session, turn, deadline))
            .await;
        self.status.turn_stop_at = Some(stop_after_cancel(deadline, proof));
    }

    fn reset_turn_model(&mut self) {
        self.turn_model = TurnModel {
            expected: self.session_expected_model.clone(),
            ..TurnModel::default()
        };
        self.status.provider_model_turn = None;
        self.status.model_mismatch = None;
    }

    /// Commit one natively observed turn terminal.
    pub(super) async fn complete_turn(&mut self, params: Value) -> Result<()> {
        let notification =
            NativeTurnCompletedNotification::decode(&params, ErrorCode::NativeProtocol)?;
        validate_session_and_turn(
            &self.status,
            &notification.session_id,
            &notification.turn_id,
        )?;
        if self.status.active_turn_id.as_deref() != Some(notification.turn_id.as_str()) {
            return self
                .record_gap("Muse terminal notification did not match the exact active turn")
                .await;
        }
        if notification.terminal == NativeTurnTerminal::Other
            && let Some(native_tag) = params["terminal"].as_str()
        {
            self.record_unclassified_native("muse.turn.completed.terminal", native_tag)
                .await?;
        }
        if self.status.view_unavailable || !notification.has_terminal_proof() {
            self.status.needs_idle_proof = true;
            if !self.status.view_unavailable {
                self.view_unavailable(&notification.session_id, NativeHistoryNoneReason::Other)
                    .await?;
            }
            // Leave the cursor and active turn in place until the daemon has
            // command-plane evidence. A projection can synthesize this frame.
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Muse native view is unavailable; terminal requires command-plane confirmation",
            ));
        }
        let model_verified =
            self.status.provider_model_turn.as_deref() == Some(notification.turn_id.as_str());
        let mismatch = self
            .status
            .model_mismatch
            .as_ref()
            .map(|(_, reason)| reason.clone());
        let contained = mismatch.is_some();
        let (status, result, native_status) = notification.terminal.projection();
        let (status_text, outcome) = if contained {
            ("failed", "failure")
        } else {
            self.flush_observed_messages(&notification.turn_id).await?;
            (status, result)
        };
        let command_id = self.status.active_command_id.clone();
        let provider_restriction = terminal_provider_restriction(&self.status, &notification);
        let secrets = SecretPolicy::new(self.secrets.iter().cloned());
        let mut data = json!({
            "turn_id": notification.turn_id,
            "status": status_text,
            "outcome": outcome,
            "native_status": native_status,
        });
        if !contained && !model_verified && notification.terminal == NativeTurnTerminal::Completed {
            data["model_unverified_reason"] = json!(eliot_core::PROVIDER_MODEL_UNNAMED);
        }
        if let Some(command_id) = command_id.as_deref() {
            data["command_id"] = json!(command_id);
        }
        // The semantic hold signal gets first claim on the bounded terminal data.
        if notification.terminal == NativeTurnTerminal::Failed {
            let origin = if provider_restriction.is_some() {
                eliot_core::FailureOrigin::Provider
            } else if notification.error.is_some() {
                eliot_core::FailureOrigin::Harness
            } else {
                eliot_core::FailureOrigin::Unknown
            };
            eliot_plugin::session::attach_failure_origin(
                &mut data,
                "muse",
                origin,
                if origin == eliot_core::FailureOrigin::Provider {
                    "MSP authRequired, typed quota or exact provider HTTP 429 refusal"
                } else {
                    "no documented structured upstream error on native terminal"
                },
                &secrets,
            );
        }
        if let Some(restriction) = provider_restriction {
            attach_provider_restriction(&mut data, restriction, &secrets);
        }
        // Optional terminal turn-aggregate usage: attach before the final
        // text so the existing bounded terminal-text accounting includes the
        // usage bytes. Absent/malformed usage never blocks or gaps this
        // terminal; it simply leaves `data.usage` unset.
        let usage = if notification.usage.is_none() {
            self.turn_completion_usage
                .as_ref()
                .filter(|(turn_id, _)| turn_id == &notification.turn_id)
                .map(|(_, usage)| usage.clone())
        } else {
            turn_usage(&notification)
        };
        if let Some(usage) = usage {
            data["usage"] = serde_json::to_value(&usage).unwrap_or(Value::Null);
        }
        // The durable terminal record keeps the structured error message,
        // falling back to the terminal reason the readback used to drop.
        let native_error = mismatch.or_else(|| turn_native_error(&notification, &secrets));
        attach_native_error(&mut data, native_error.as_deref(), &secrets);
        if contained {
            data["native_error"]["code"] = json!("model_mismatch");
            eliot_plugin::session::attach_failure_origin(
                &mut data,
                "muse",
                eliot_core::FailureOrigin::Harness,
                "Muse raw provider response model check",
                &secrets,
            );
        }
        if let Some(text) = self.messages.final_text.as_ref() {
            attach_final_text(&mut data, text);
        }
        let native_id = event_id(
            self.status.session_id.as_deref().unwrap_or_default(),
            &notification.turn_id,
            &notification.turn_id,
            "turn.completed",
        )?;
        let committed = match self.commit_event("turn.completed", native_id, data).await {
            Ok(()) => true,
            Err(error) if error.failure_where.as_deref() == Some("plugin.events.put") => false,
            Err(error) => return Err(error),
        };
        let dead_turn_id = notification.turn_id.clone();
        if committed {
            self.status.turn_stop_at = None;
        }
        self.status.last_turn = Some(TurnFacts {
            command_id,
            turn_id: notification.turn_id,
            status: Some(status_text.to_owned()),
            final_text: self.messages.final_text.take(),
            native_error,
            terminal: true,
        });
        self.status.active_turn_id = None;
        self.status.active_command_id = None;
        self.active_native_command_id = None;
        self.turn_completion_usage = None;
        self.messages = TurnMessages::default();
        self.status.clear_stale_idle_latch();
        // A definite Store rejection leaves degraded coverage and requires a
        // fresh native idle proof before the next send. The host owns the gap.
        self.status.needs_idle_proof = !committed;
        self.status.source_unknown |= !committed;
        if self
            .status
            .last_turn
            .as_ref()
            .and_then(|turn| turn.native_error.as_deref())
            .is_some_and(is_mcp_startup_audit_failure)
        {
            self.status.mcp_startup_audit_failed = true;
        }
        self.gap_reported = false;
        // The turn's requests die with it: drop them locally (their Store
        // rows stay bound to the dead turn, so no later reply can address
        // them) and swallow their late resolutions. Resume orphans that never
        // materialized clear silently — they belonged to a dead turn too.
        let dropped = self
            .pending_requests
            .iter()
            .filter(|(_, entry)| entry.request.turn_id == dead_turn_id)
            .filter_map(|(id, entry)| {
                pending_native_id(&entry.request).map(|native| (id.clone(), native.to_owned()))
            })
            .collect::<Vec<_>>();
        if !dropped.is_empty() {
            let observed = self.observe();
            for (request_id, native_id) in dropped {
                self.pending_requests.remove(&request_id);
                self.native_index.remove(&native_id);
                self.remember_dropped(native_id, observed);
            }
        }
        self.expected_requests.clear();
        // Parent completion keeps child tracking: workflow children outlive
        // the parent turn and settle on their own terminal revisions.
        if committed {
            self.commit_turn_session_usage(&dead_turn_id).await
        } else {
            Ok(())
        }
    }
}

/// Native failure text for one terminal `turn/completed`: the structured
/// error message first, the terminal reason when a failed turn carried no
/// error. A vendor reason on a completed or cancelled turn never surfaces
/// as a native error. Redacted and bounded for the turn readback; turns
/// with no native text (successes, silent cancels) stay `None` so the
/// readback keeps proving nothing it was not told.
pub(crate) fn turn_native_error(
    notification: &NativeTurnCompletedNotification,
    policy: &SecretPolicy,
) -> Option<String> {
    let message = match notification.error.as_ref() {
        Some(error) => Some(error.message.as_str()),
        None if notification.terminal == NativeTurnTerminal::Failed => {
            notification.reason.as_deref()
        }
        None => None,
    }?;
    if message.trim().is_empty() {
        return None;
    }
    let redacted = policy.redact_text(message);
    if redacted.trim().is_empty() {
        return None;
    }
    const MAX_NATIVE_ERROR_BYTES: usize = 4 * 1024;
    if redacted.len() <= MAX_NATIVE_ERROR_BYTES {
        return Some(redacted);
    }
    let mut end = MAX_NATIVE_ERROR_BYTES;
    while !redacted.is_char_boundary(end) {
        end -= 1;
    }
    Some(redacted[..end].to_owned())
}

fn terminal_provider_restriction(
    status: &EventStatus,
    notification: &NativeTurnCompletedNotification,
) -> Option<ProviderRestriction> {
    if status.session_id.as_deref() != Some(notification.session_id.as_str())
        || status.active_turn_id.as_deref() != Some(notification.turn_id.as_str())
    {
        return None;
    }
    notification.provider_restriction()
}

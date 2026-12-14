use super::*;

impl EventProcessor {
    fn complete_deadline_turn(&mut self, completed_turn: &str) {
        if let Some(activity) = &self.deadline_activity {
            activity.send_if_modified(|activity| {
                if matches!(activity, AgentDeadlineActivity::Turn { turn_id, .. } if turn_id == completed_turn) {
                    *activity = AgentDeadlineActivity::Idle;
                    return true;
                }
                false
            });
        }
    }

    pub(super) async fn close_open_tools(&mut self, turn_id: &str, command_id: &str) -> Result<()> {
        while let Some((item_id, tool)) = self.open_tools.first_key_value() {
            let item_id = item_id.clone();
            let native_id = event_id(
                self.status.thread_id.as_deref().unwrap_or_default(),
                turn_id,
                &item_id,
                "tool.completed",
            )?;
            let data = json!({
                "command_id": command_id,
                "turn_id": turn_id,
                "item_id": item_id,
                "tool": tool,
                "status": "unknown",
            });
            self.commit_event("tool.completed", native_id, data).await?;
            self.open_tools.remove(&item_id);
        }
        Ok(())
    }

    /// Fold one `thread/tokenUsage/updated` into the generation's retained
    /// session snapshot and, when it names the exact active turn, into that
    /// turn's usage baseline. The first update for a turn captures the
    /// baseline (cumulative `total` minus that update's per-response `last`);
    /// later updates only advance the latest cumulative `total`. An update
    /// naming any other turn (late, stale, or pre-association) leaves the
    /// turn baseline alone without a gap: the terminal turn keeps null usage
    /// rather than another turn's counters. An update without the cumulative
    /// `total` cannot anchor the robust difference, so it leaves the turn
    /// baseline alone. The cumulative per-thread `total` and
    /// `modelContextWindow` capacity always merge into the retained session
    /// snapshot after exact thread validation and update the live projection.
    /// The terminal writes one `session.usage` event; session facts never
    /// become turn expenditure. Structural mismatch (wrong thread, malformed
    /// body) gaps like any other notification arm.
    pub(super) async fn note_token_usage(&mut self, params: &Value) -> Result<()> {
        let notification: NativeThreadTokenUsageUpdatedNotification =
            serde_json::from_value(params.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex thread/tokenUsage/updated did not match the 0.167 schema",
                )
            })?;
        validate_thread_and_turn(&self.status, &notification.thread_id, &notification.turn_id)?;
        let last = &notification.token_usage.last;
        let response = last.has_response_counters();
        self.first_call_usage.observe_for_turn(
            self.status.active_turn_id.as_deref(),
            &notification.turn_id,
            response,
            call_input_tokens("codex", last.input_tokens, None, None),
        );
        if self.status.active_turn_id.as_deref() == Some(notification.turn_id.as_str()) {
            observe_turn_usage(&mut self.turn_usage, &notification.token_usage);
        }
        if let Some((turn_id, snapshots)) = self.late_turn_usage.as_mut()
            && turn_id == &notification.turn_id
            && observe_turn_usage(snapshots, &notification.token_usage)
            && let Some(usage) = snapshots.as_ref().and_then(TurnUsageSnapshots::expenditure)
        {
            let (native_id, data) =
                late_turn_report(&notification.thread_id, &notification.turn_id, &usage)?;
            self.commit_event("turn.usage", native_id, data).await?;
        }
        let sample_turn = self.status.active_turn_id.clone();
        if sample_turn
            .as_deref()
            .is_some_and(|turn| turn != notification.turn_id)
        {
            return Ok(());
        }
        let Some(merged) = session_usage_from_token_usage(
            &notification.token_usage,
            self.session_usage.as_ref(),
            &mut self.usage_window,
            &notification.turn_id,
        ) else {
            return Ok(());
        };
        if self.session_usage.as_ref() == Some(&merged) && self.session_usage_turn == sample_turn {
            return Ok(());
        }
        self.session_usage = Some(merged.clone());
        self.session_usage_turn = sample_turn.clone();
        let _ = self
            .stream_source()
            .report_session_usage_sample(merged, sample_turn.as_deref())
            .await;
        Ok(())
    }

    pub(super) fn is_repeated_terminal(&self, method: &str, params: &Value) -> bool {
        method == "turn/completed"
            && self
                .status
                .thread_id
                .as_deref()
                .is_some_and(|thread| params["threadId"].as_str() == Some(thread))
            && self.status.last_turn.as_ref().is_some_and(|last| {
                last.terminal
                    && params["turn"]["id"].as_str() == Some(last.turn_id.as_str())
                    && params["turn"]["status"].as_str() == last.status.as_deref()
            })
    }

    pub(super) async fn settle_readback(
        &mut self,
        thread_id: &str,
        turn: Value,
        final_text: Option<String>,
    ) -> Result<()> {
        let params = json!({"threadId": thread_id, "turn": turn});
        if self.is_repeated_terminal("turn/completed", &params) {
            return Ok(());
        }
        if self.status.thread_id.as_deref() != Some(thread_id)
            || !self
                .status
                .active_turn_id
                .as_deref()
                .is_some_and(|id| params["turn"]["id"].as_str() == Some(id))
            || !matches!(
                params["turn"]["status"].as_str(),
                Some("completed" | "interrupted" | "failed")
            )
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Codex readback did not prove the exact associated terminal turn",
            ));
        }
        if self.final_text.is_none() {
            self.final_text = final_text;
        }
        self.complete_turn(params).await
    }

    pub(super) async fn complete_turn(&mut self, params: Value) -> Result<()> {
        let native_status = raw_turn_status(&params).unwrap_or_default().to_owned();
        let notification: NativeTurnCompletedNotification = serde_json::from_value(params)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex turn/completed notification was malformed",
                )
            })?;
        validate_thread_and_turn(&self.status, &notification.thread_id, &notification.turn.id)?;
        if self.status.active_turn_id.as_deref() != Some(notification.turn.id.as_str()) {
            return self
                .record_gap("Codex terminal notification did not match the exact active turn")
                .await;
        }
        if matches!(&notification.turn.status, NativeTurnStatus::Other) {
            self.record_unclassified_native("codex.native_rpc.turn_status", &native_status)
                .await?;
        }
        let completed_turn_id = notification.turn.id.clone();
        self.settle_spawn_window();
        if notification.turn.status == NativeTurnStatus::InProgress {
            return self
                .record_gap("Codex turn/completed carried a nonterminal inProgress status")
                .await;
        }
        if notification.turn.status != NativeTurnStatus::Other {
            self.complete_deadline_turn(&completed_turn_id);
        }
        let status_text = turn_status(&notification.turn.status);
        let command_id = self.status.active_command_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Codex terminal turn has no Eliot command",
            )
        })?;
        let withheld_fact = if notification.turn.status == NativeTurnStatus::Failed {
            notification
                .turn
                .error
                .as_ref()
                .and_then(NativeTurnError::response_withheld_fact)
        } else {
            None
        };
        let provider_response_withheld = withheld_fact.is_some();
        let secrets = SecretPolicy::new(self.secrets.iter().cloned());
        let mut data = json!({
            "command_id": command_id.clone(),
            "turn_id": notification.turn.id,
            "status": status_text,
            "outcome": turn_outcome(&notification.turn.status),
            "native_status": turn_status(&notification.turn.status),
        });
        // Provider facts get first claim on the bounded terminal data.
        let failed_origin = (notification.turn.status == NativeTurnStatus::Failed).then(|| {
            failed_turn_origin(notification.turn.error.as_ref(), provider_response_withheld)
        });
        if let Some((origin, evidence)) = failed_origin {
            eliot_plugin::session::attach_failure_origin(
                &mut data, "codex", origin, evidence, &secrets,
            );
            if let Some(fact) = &withheld_fact {
                crate::native::types::attach_response_withheld_fact(&mut data, fact);
            }
        }
        if !provider_response_withheld
            && let Some(restriction) = terminal_provider_restriction(&self.status, &notification)
        {
            attach_provider_restriction(&mut data, restriction, &secrets);
            if !self.status.source_unknown
                && !self.transport_loss
                && !self.turn_has_work_or_uncertain_effects
                && !has_non_user_items(&notification.turn.items)
                && notification
                    .turn
                    .error
                    .as_ref()
                    .is_some_and(NativeTurnError::upstream_request_refused)
            {
                data["provider_request_refused_before_work"] = Value::Bool(true);
            }
        }
        // Optional turn expenditure from `thread/tokenUsage/updated`
        // (latest cumulative snapshot minus the turn-start baseline):
        // attach before `attach_final_text` so the existing bounded
        // terminal-text accounting includes the usage bytes. A repeated
        // notification leaves the difference unchanged instead of double
        // counting, and raw `last` deltas are never summed; a missing or
        // foreign-turn baseline leaves `data.usage` unset.
        let turn_usage_snapshot = self.turn_usage.take();
        let turn_usage = turn_usage_snapshot
            .as_ref()
            .and_then(TurnUsageSnapshots::expenditure);
        if let Some(usage) = self.first_call_usage.finish("turn", turn_usage) {
            data["usage"] = serde_json::to_value(&usage).unwrap_or(Value::Null);
        }
        attach_native_error(&mut data, notification.turn.error.as_ref(), &secrets);
        let native_error = data.get("native_error").cloned();
        if let Some(text) = self.final_text.as_ref() {
            attach_final_text(&mut data, text);
        }
        let native_id = event_id(
            self.status.thread_id.as_deref().unwrap_or_default(),
            &notification.turn.id,
            &notification.turn.id,
            "turn.completed",
        )?;
        self.close_open_tools(&notification.turn.id, &command_id)
            .await?;
        let terminal_recorded = match self.commit_event("turn.completed", native_id, data).await {
            Ok(()) => true,
            Err(error) if error.failure_where.as_deref() == Some("plugin.events.put") => {
                // The host owns the gap. The terminal notification still proves
                // these native handles can be released.
                self.status.source_unknown = true;
                false
            }
            Err(error) => return Err(error),
        };
        if terminal_recorded {
            self.late_turn_usage = Some((notification.turn.id.clone(), turn_usage_snapshot));
            self.status.network_permission_revoked |= notification.turn.status
                == NativeTurnStatus::Failed
                && notification.turn.error.as_ref().is_some_and(|error| {
                    error.message.trim() == crate::host::NETWORK_PERMISSION_REVOKED
                });
        }
        let closed_requests = self
            .transport_requests
            .iter()
            .filter(|(_, request_id)| {
                self.pending_requests
                    .get(request_id.as_str())
                    .is_some_and(|entry| entry.request.turn_id == notification.turn.id)
            })
            .map(|(key, request_id)| (key.clone(), request_id.clone()))
            .collect::<Vec<_>>();
        for (key, request_id) in closed_requests {
            self.pending_requests.remove(&request_id);
            self.transport_requests.remove(&key);
            self.remember_resolved_transport(key);
        }
        if notification.turn.status == NativeTurnStatus::Completed {
            self.status.session_history_failure_at = None;
        }
        self.status.last_turn = Some(TurnFacts {
            command_id,
            turn_id: notification.turn.id,
            status: Some(status_text),
            final_text: self.final_text.take(),
            terminal: true,
            native_error,
            origin: failed_origin.map(|(origin, _)| origin),
            origin_evidence: failed_origin.map(|(_, evidence)| evidence),
            provider_response_withheld_evidence: withheld_fact
                .as_ref()
                .map(|_| crate::native::types::WITHHELD_LEGACY_EVIDENCE),
            provider_response_withheld_fact: withheld_fact,
        });
        self.status.active_turn_id = None;
        self.status.active_command_id = None;
        if terminal_recorded
            && self.session_usage_turn.as_deref() == Some(completed_turn_id.as_str())
            && let Some(usage) = self.session_usage.clone()
        {
            let native_id = event_id(
                self.status.thread_id.as_deref().unwrap_or_default(),
                &completed_turn_id,
                "session",
                "session.usage",
            )?;
            self.commit_event("session.usage", native_id, json!({"usage": usage}))
                .await?;
            self.session_usage_turn = None;
        }
        Ok(())
    }

    pub(super) async fn finish_stop(&mut self) -> Result<()> {
        let stopped = self.status.stopped;
        if !self.stream_source().needs_stop_settlement(stopped)? {
            return Ok(());
        }
        if let (Some(turn_id), Some(command_id)) = (
            self.status.active_turn_id.clone(),
            self.status.active_command_id.clone(),
        ) {
            self.close_open_tools(&turn_id, &command_id).await?;
        }
        self.recover_stopped_child_terminals().await;
        let session = self.status.thread_id.clone();
        self.stream_source()
            .commit_session_end(session.as_deref())
            .await?;
        if let (Some(command_id), Some(turn_id)) = (
            self.status.active_command_id.clone(),
            self.status.active_turn_id.clone(),
        ) {
            self.status.last_turn = Some(TurnFacts {
                command_id,
                turn_id,
                status: None,
                final_text: None,
                terminal: false,
                provider_response_withheld_evidence: None,
                provider_response_withheld_fact: None,
                native_error: None,
                origin: None,
                origin_evidence: None,
            });
        }
        self.status.stopped = true;
        self.status.ready = false;
        self.status.active_command_id = None;
        self.status.active_turn_id = None;
        self.turn_usage = None;
        self.late_turn_usage = None;
        self.first_call_usage = FirstCallUsage::default();
        Ok(())
    }
}

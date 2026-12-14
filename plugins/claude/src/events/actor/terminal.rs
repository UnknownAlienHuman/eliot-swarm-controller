use super::{EventProcessor, TurnFacts, TurnOutcome};
use crate::native::types::{
    ResultRecord, attach_mcp_readback, result_session_usage, result_usage, transcript_config_roots,
    transcript_usage_in,
};
use eliot_core::{
    Error, ErrorCode, Result, SecretPolicy, TurnOutcome as TerminalOutcome, TurnUsage,
};
use eliot_plugin::session::{attach_final_text, attach_native_error};
use serde_json::{Value, json};

impl EventProcessor {
    pub(super) async fn complete_turn(&mut self, record: &Value) -> Result<()> {
        let parsed: ResultRecord = serde_json::from_value(record.clone()).map_err(|_| {
            Error::new(
                ErrorCode::NativeProtocol,
                "Claude result did not match its envelope",
            )
        })?;
        if let Some(session_id) = parsed.session_id.as_deref() {
            self.check_session(session_id)?;
        }
        if self.pending_turn.is_none()
            && self
                .status
                .accept_compact_result(record, &parsed, &self.compact_inputs)
        {
            return Ok(());
        }
        let manual_compaction_completed = parsed.terminal_reason.trim().is_empty()
            && self.manual_compaction_turn.as_ref().is_some_and(|turn| {
                self.status.active_turn_id.as_ref() == Some(turn)
                    && !parsed.names_only_other_inputs(turn)
            })
            && self.status.session_id.is_some()
            && parsed.session_id == self.status.session_id
            && record.get("subtype").and_then(Value::as_str) == Some("success")
            && record.get("is_error").and_then(Value::as_bool) == Some(false);
        if parsed.terminal_reason.trim().is_empty() && !manual_compaction_completed {
            return self
                .record_gap("Claude result omitted its terminal reason")
                .await;
        }
        // A result may be the first frame to prove that Claude consumed the
        // pending send inside the native run. Bind before committing it.
        if self.status.native_unbound
            && self
                .pending_turn
                .as_ref()
                .is_some_and(|pending| parsed.names_input(&pending.turn_id))
        {
            self.settle_pending_lifecycle(crate::native::types::CommandLifecycleState::Started)
                .await?;
        }
        // Only a result naming other inputs accounts for the prefix. A
        // result without input UUIDs can finish an already-associated turn.
        if self
            .active_input
            .as_deref()
            .is_some_and(|input| parsed.names_only_other_inputs(input))
        {
            self.native_prefix_ended = true;
            self.prefix_usage = TurnUsage::sum_native(
                "main_loop_turn",
                self.prefix_usage
                    .take()
                    .into_iter()
                    .chain(result_usage(record)),
            );
            return Ok(());
        }
        if self.status.active_turn_id.is_none()
            && parsed
                .origin
                .as_ref()
                .is_some_and(|origin| origin.kind == "task-notification")
        {
            self.status.background_continuation = false;
            return self
                .record_coverage_gap(
                    "Claude task-notification result had no observed native turn start",
                    &["message", "tool"],
                )
                .await;
        }
        let Some(turn_id) = self.status.active_turn_id.clone() else {
            if let Some(pending) = self.pending_turn.take() {
                // An uncorrelated terminal before association cannot prove the
                // pending input ran; its fate stays unknown.
                self.settle_pending(
                    pending,
                    TurnOutcome::Unknown(
                        "Claude terminal record did not match the exact active turn".to_owned(),
                    ),
                );
            }
            return self
                .record_gap("Claude terminal record did not match the exact active turn")
                .await;
        };
        let command_id = self.status.active_command_id.clone();
        self.cancel_hook_callbacks_for_turn(&turn_id);
        // Unanswered asks die with their turn: close them before the terminal
        // commit, without a command binding.
        self.close_pending_requests(Some(&turn_id)).await?;
        if self
            .status
            .last_turn
            .as_ref()
            .is_some_and(|last| last.turn_id == turn_id && last.terminal)
        {
            return Ok(());
        }
        // The native /compact control result has a success subtype and no
        // terminal reason. Its already committed boundary ties it to this turn.
        let reported = native_terminal_reason(&parsed.terminal_reason);
        if reported == TerminalOutcome::Unknown && !manual_compaction_completed {
            self.record_unclassified("claude.result.terminal_reason", &parsed.terminal_reason)
                .await?;
        }
        let secrets = SecretPolicy::new(self.secrets.iter().cloned());
        let terminal_reason = if manual_compaction_completed {
            String::new()
        } else if reported == TerminalOutcome::Unknown {
            "other".to_owned()
        } else {
            secrets.redact_text(&parsed.terminal_reason)
        };
        let outcome = eliot_plugin::settle::terminal_outcome_with_manual_compaction(
            reported,
            self.native_provider_restriction
                .as_ref()
                .map(|restriction| restriction.kind),
            record.get("subtype").and_then(Value::as_str) == Some("success")
                && record.get("is_error").and_then(Value::as_bool) == Some(false),
            manual_compaction_completed,
        );
        let mut data = json!({
            "command_id": command_id.clone(),
            "turn_id": turn_id.clone(),
            "status": if outcome == TerminalOutcome::Failure { "failed" } else if manual_compaction_completed { "completed" } else { &terminal_reason },
            "outcome": outcome,
        });
        if !manual_compaction_completed {
            data["native_status"] = json!(terminal_reason);
        }
        self.scope_turn_command(&mut data);
        let mut provider_restriction = self.native_provider_restriction.take();
        let rate_limit_event = self.native_rate_limit_event.take();
        if outcome == TerminalOutcome::Failure {
            let error = self.native_failure.take();
            if let Some(rate_limit_event) = rate_limit_event.filter(|event| {
                self.status.session_id.as_deref() == Some(event.session_id.as_str())
                    && event.turn_id == turn_id
            }) {
                match provider_restriction.as_mut() {
                    Some(restriction)
                        if restriction.kind == eliot_core::ProviderRestrictionKind::RateLimit =>
                    {
                        restriction.retry_after =
                            restriction.retry_after.max(rate_limit_event.retry_after);
                    }
                    None => {
                        provider_restriction = Some(eliot_core::ProviderRestriction {
                            kind: eliot_core::ProviderRestrictionKind::RateLimit,
                            retry_after: rate_limit_event.retry_after,
                            code: Some("rate_limit_event".to_owned()),
                            http_status: None,
                        });
                    }
                    _ => {}
                }
            }
            if error
                .as_ref()
                .is_some_and(|error| error.code == ErrorCode::QuotaExhausted)
            {
                data["native_error"] =
                    json!({"code":"quota_exhausted", "message":"provider billing/quota refusal"});
            } else if let Some(error) = &error
                && error.code != ErrorCode::Unknown
            {
                attach_native_error(&mut data, Some(error.message.as_str()), &secrets);
                if let Some(native_error) = data["native_error"].as_object_mut() {
                    native_error.insert("code".to_owned(), json!(error.code));
                }
            }
            // A classified restriction remains authoritative when the assistant
            // only supplied an unknown API kind.
            let attributed_error = error
                .as_ref()
                .filter(|error| error.code != ErrorCode::Unknown || provider_restriction.is_none());
            let failure_origin = attributed_error
                .and_then(|error| error.origin)
                .or_else(|| {
                    provider_restriction
                        .as_ref()
                        .map(|_| eliot_core::FailureOrigin::Provider)
                })
                .unwrap_or(eliot_core::FailureOrigin::Unknown);
            let failure_evidence = attributed_error
                .and_then(|error| error.origin_evidence.as_deref())
                .unwrap_or(if provider_restriction.is_some() {
                    "rate_limit_event reported rejected status for this session and turn"
                } else {
                    "terminal reason lacks a structured assistant API error"
                });
            if let Some(provider_restriction) = provider_restriction {
                eliot_plugin::session::attach_provider_restriction(
                    &mut data,
                    provider_restriction,
                    &secrets,
                );
            }
            eliot_plugin::session::attach_failure_origin(
                &mut data,
                "claude",
                failure_origin,
                failure_evidence,
                &secrets,
            );
        }
        // Absent or malformed native usage leaves `data.usage` unset.
        // Attaches before `attach_final_text` so the existing bounded
        // terminal-text accounting includes the usage bytes.
        let turn_usage = match self.prefix_usage.take() {
            Some(prefix) => TurnUsage::sum_native(
                "main_loop_turn",
                std::iter::once(prefix).chain(result_usage(record)),
            ),
            None => result_usage(record),
        };
        if let Some(usage) = self.first_call_usage.finish("main_loop_turn", turn_usage) {
            data["usage"] = serde_json::to_value(&usage).unwrap_or(Value::Null);
        }
        // Proven MCP surface from the owned stream's `system`/`init`
        // record: attached once observed, so the first terminal after init
        // carries the readback into the effective set. Unobserved stays
        // unattached and the effective set stays unknown.
        attach_mcp_readback(&mut data, self.init_mcp_servers.as_deref());
        data["eliot_skill_plugin_load"] = json!(self.status.eliot_skill_plugin_load);
        // Optional session-scoped fact from the terminal record (latest
        // main-thread single-call context, cumulative `modelUsage` counters,
        // cumulative `total_cost_usd`, and model window where reported), held
        // for the session fact that commits after the accepted terminal.
        // The stream binds the latest assistant message. Its finalized
        // transcript entry provides occupancy and the result supplies capacity.
        let session_id = self.status.session_id.clone().unwrap_or_default();
        let latest_message = self.latest_context_message.take();
        let latest_model = latest_message.as_ref().map(|(model, _)| model.clone());
        if let Some(model) = &latest_model {
            data["effective_model"] = json!(model);
        }
        let context_used = if let Some(message) = latest_message {
            let roots = transcript_config_roots();
            tokio::task::spawn_blocking(move || transcript_usage_in(&roots, &session_id, message))
                .await
                .ok()
                .flatten()
        } else {
            None
        };
        let session_usage = result_session_usage(record, latest_model.as_deref(), context_used);
        let final_text = self.final_text.take();
        if self.empty_after_tool_hooks > 0 {
            data["empty_after_tool_hooks"] =
                json!(std::mem::take(&mut self.empty_after_tool_hooks));
        }
        if let Some(text) = final_text {
            // Attach the one final native message; the shared boundary
            // accounts for its event payload size.
            attach_final_text(&mut data, &secrets.redact_text(&text));
        }
        let session_id = self.status.session_id.as_deref().unwrap_or_default();
        let native_id = format!("claude:{session_id}:{turn_id}:turn.completed");
        // Publish the observed terminal BEFORE the commit resolves: the host
        // may snapshot as soon as it receives the batch, and a control
        // racing the terminal must see the finished turn (same order as the
        // association path, which binds active before its own commit). It
        // stays `write_pending` until the commit resolves; a failed commit
        // keeps this terminal as the turn's evidence.
        let session_turn_id = turn_id.clone();
        self.status.last_turn = Some(TurnFacts {
            command_id,
            turn_id,
            status: outcome.terminal_status().map(str::to_owned),
            native_status: (!manual_compaction_completed).then_some(terminal_reason),
            final_text: data
                .get("final_text")
                .and_then(Value::as_str)
                .map(str::to_owned),
            terminal: true,
            write_pending: true,
        });
        self.status.active_turn_id = None;
        self.manual_compaction_turn = None;
        self.status.active_command_id = None;
        self.status.native_unbound = false;
        self.status.wake_cancel_pending = false;
        self.last_input = self.active_input.take();
        self.native_prefix_ended = false;
        self.interrupted_turn = None;
        self.tool_use_turns.clear();
        self.cancelled_hook_requests.clear();
        self.clear_tool_tracking();
        self.tool_coverage_gap_reported = false;
        self.tool_use_tracking_fenced = false;
        self.publish_now();
        let committed = self.commit_event("turn.completed", native_id, data).await;
        if let Some(last) = self.status.last_turn.as_mut() {
            last.write_pending = false;
        }
        self.publish_now();
        committed?;
        // Session-scoped tokens/cost commit as their own `session.usage`
        // fact after the accepted terminal, so session scope and turn scope
        // can never be confused.
        if let Some(session_usage) = session_usage {
            let session_id = self.status.session_id.as_deref().unwrap_or_default();
            let native_id = format!("claude:{session_id}:{session_turn_id}:session.usage");
            self.commit_event(
                "session.usage",
                native_id,
                json!({
                    "usage": session_usage,
                    "boundary_turn_id": session_turn_id,
                }),
            )
            .await?;
        }
        Ok(())
    }
}

/// Classify one Claude terminal reason without assigning an outcome to a new
/// native value. The raw reason remains available for the neutral diagnostic
/// and `native_status` readback.
fn native_terminal_reason(reason: &str) -> TerminalOutcome {
    match reason.trim() {
        "success" | "completed" => TerminalOutcome::Success,
        "cancelled" | "interrupted" | "aborted_streaming" | "aborted_tools" => {
            TerminalOutcome::Interrupted
        }
        "error" | "failed" | "failure" => TerminalOutcome::Failure,
        reason => {
            let lower = reason.to_lowercase();
            if lower.starts_with("api_error")
                || lower.starts_with("error")
                || lower.starts_with("failed")
                || lower.starts_with("failure")
            {
                TerminalOutcome::Failure
            } else {
                TerminalOutcome::Unknown
            }
        }
    }
}

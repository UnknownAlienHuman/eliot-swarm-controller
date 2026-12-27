use super::{EventProcessor, HookConsumerState, ToolUseBinding, is_main_thread};
use crate::native::types::{
    assistant_call_input, assistant_model, assistant_text, assistant_tool_use_count,
    assistant_tool_use_ids, assistant_tool_uses, user_tool_results,
};
use eliot_core::limits::MAX_TOOL_COMMAND_BYTES;
use eliot_core::{ContextEditPath, Error, ErrorCode, NativeEvent, Result, SecretPolicy};
use eliot_plugin::MAX_EVENT_BYTES;
use eliot_plugin::session::{attach_native_error, is_blank_native_text};
use serde_json::{Value, json};

const MAX_TOOL_USE_BINDINGS: usize = 128;
const MAX_BACKGROUND_TOOLS: usize = 64;

impl EventProcessor {
    pub(super) async fn observe_assistant(&mut self, record: &Value) -> Result<()> {
        if let Some(session_id) = record.get("session_id").and_then(Value::as_str) {
            self.check_session(session_id)?;
        }
        let Some(turn_id) = self.status.active_turn_id.clone() else {
            if self.pending_turn.is_some() || !self.status.ready {
                self.buffer_record(record.clone());
                return Ok(());
            }
            return self
                .record_coverage_gap(
                    "Claude message arrived outside an associated input; message was not attributed",
                    &["message"],
                )
                .await;
        };
        let main_thread = is_main_thread_assistant(record);
        let model = assistant_model(record);
        let model_output = main_thread
            && record.get("error").is_none_or(Value::is_null)
            && model.as_deref() != Some("<synthetic>");
        self.first_call_usage
            .observe(model_output, assistant_call_input(record));
        if main_thread {
            self.latest_context_message = if model_output {
                model.clone().zip(
                    record["message"]["id"]
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .map(str::to_owned),
                )
            } else {
                None
            };
        }
        let has_tool_uses = main_thread && assistant_tool_use_count(record) > 0;
        let text = assistant_text(record);
        if main_thread {
            let native_error_kind = record.get("error").and_then(Value::as_str);
            self.native_failure =
                native_error_kind.map(|kind| claude_api_failure(kind, &text, &self.secrets));
            self.native_provider_restriction =
                native_error_kind.and_then(claude_provider_restriction);
            if has_tool_uses {
                self.final_text = None;
            }
            self.bind_tool_uses(record, &turn_id);
            self.observe_tool_uses(record).await?;
        }
        let observed_model = model.filter(|_| model_output);
        if is_blank_native_text(&text) {
            if let Some(model) = observed_model {
                self.message_seq = self.message_seq.saturating_add(1);
                let session_id = self.status.session_id.as_deref().unwrap_or_default();
                let native_id = format!("claude:{session_id}:{turn_id}:model:{}", self.message_seq);
                let mut data = json!({
                    "command_id": self.status.active_command_id,
                    "turn_id": turn_id,
                    "model": model,
                });
                self.scope_turn_command(&mut data);
                self.commit_event("turn.model_observed", native_id, data)
                    .await?;
            }
            return Ok(());
        }
        let text = SecretPolicy::new(self.secrets.iter().cloned()).redact_text(&text);
        let command_id = self.status.active_command_id.as_deref();
        let mut data = json!({
            "command_id": command_id,
            "turn_id": turn_id,
            "text": text.clone(),
        });
        self.scope_turn_command(&mut data);
        if let Some(id) = record["message"]["id"]
            .as_str()
            .filter(|id| eliot_core::api::valid_preview_id(id))
        {
            data["message_id"] = Value::String(id.to_owned());
        }
        if let Some(model) = observed_model {
            data["model"] = Value::String(model);
        }
        if !model_output {
            data["model_output"] = Value::Bool(false);
        }
        self.message_seq = self.message_seq.saturating_add(1);
        let session_id = self.status.session_id.as_deref().unwrap_or_default();
        let native_id = format!("claude:{session_id}:{turn_id}:message:{}", self.message_seq);
        // Keep every assistant message in the event stream, but expose only
        // the last visible message after the turn's final tool call.
        if model_output && !has_tool_uses {
            self.final_text = Some(text.clone());
        }
        // A message-event gap does not erase text already observed for the
        // terminal payload; the shared final-text boundary bounds that field.
        if self.task.is_some() {
            self.commit_event("message.completed", native_id, data)
                .await?;
        } else {
            self.stream_source().commit_message(native_id, data).await?;
        }
        Ok(())
    }

    /// Commit `tool.started` for the main-thread `tool_use` blocks of one
    /// `assistant` record, bound to the exact active turn and generation
    /// with the native `tool_use.id` as the item id. Runs only while the
    /// id binding is unfenced; a fenced turn reports incomplete coverage,
    /// never a misbound tool record. Nameless invocations cannot
    /// label a tool record and are reported as one coverage gap.
    async fn observe_tool_uses(&mut self, record: &Value) -> Result<()> {
        if assistant_tool_use_count(record) > assistant_tool_uses(record).len() {
            self.record_tool_coverage_gap("Claude tool use omitted its tool name or id")
                .await?;
        }
        if self.tool_use_tracking_fenced {
            return self
                .record_tool_coverage_gap(
                    "Claude tool tracking bound or identity conflict fenced this turn",
                )
                .await;
        }
        let Some(turn_id) = self.status.active_turn_id.clone() else {
            return Ok(());
        };
        let command_id = self.status.active_command_id.clone();
        let mut events = Vec::new();
        for tool_use in assistant_tool_uses(record) {
            self.tool_names
                .entry(tool_use.id.clone())
                .or_insert_with(|| {
                    let path = tool_use.edit_path.as_deref().and_then(|path| {
                        let policy = SecretPolicy::new(self.secrets.iter().cloned());
                        match eliot_plugin::edit_path::evidence(
                            &self.workspace.to_string_lossy(),
                            path,
                            &policy,
                        ) {
                            Some(ContextEditPath::Relative { path })
                                if eliot_core::api::valid_diff_path(&path) =>
                            {
                                Some(path)
                            }
                            _ => None,
                        }
                    });
                    (tool_use.name.clone(), path)
                });
            if !self.tools_started.insert(tool_use.id.clone()) {
                continue;
            }
            let mut data = json!({
                "command_id": command_id,
                "turn_id": turn_id,
                "item_id": tool_use.id,
                "tool": tool_use.name,
            });
            if tool_use.name == "Bash" {
                data["tool_kind"] = json!("shell");
            }
            self.scope_turn_command(&mut data);
            if let Some(at) = eliot_plugin::quota::rfc3339_ms(record.get("timestamp")) {
                data["native_at_ms"] = json!(at);
            }
            // Past the bound the end of this task could not be reported, so
            // the call stays an ordinary one: a duplicate wake, never a lost one.
            if tool_use.run_in_background && self.background_tools.len() < MAX_BACKGROUND_TOOLS {
                data["native_background"] = json!(true);
                self.background_tools
                    .insert(tool_use.id.clone(), turn_id.clone());
            }
            if let Some(command) = &tool_use.command {
                let policy = SecretPolicy::new(self.secrets.iter().cloned());
                let redacted = policy.redact_text(command);
                data["command_truncated"] = json!(redacted.len() > MAX_TOOL_COMMAND_BYTES);
                data["command"] =
                    Value::String(policy.redact_bounded(&redacted, MAX_TOOL_COMMAND_BYTES));
            }
            if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
                self.commit_tool_facts(events).await?;
                return self
                    .record_gap("Claude tool start exceeded the persisted-event bound")
                    .await;
            }
            let session_id = self.status.session_id.as_deref().unwrap_or_default();
            let native_id = format!("claude:{session_id}:{turn_id}:tool.started:{}", tool_use.id);
            events.push(NativeEvent {
                kind: "tool.started".to_owned(),
                native_id,
                data,
                ts: None,
            });
        }
        self.commit_tool_facts(events).await
    }

    /// Commit `tool.completed` for the main-thread `tool_result` blocks of
    /// one `user` record, bound to the exact active turn and generation
    /// with the native `tool_use.id` as the item id. The result blocks
    /// carry no tool name, so the completion reads it back from the
    /// matching `tool_use` block seen on this turn; a result with no known
    /// invocation is a coverage gap, never a guessed tool. The native
    /// status is the frame's own verdict: `error` when `is_error` is true,
    /// `completed` otherwise.
    pub(super) async fn observe_user(&mut self, record: &Value) -> Result<()> {
        let results = user_tool_results(record);
        if results.is_empty() {
            return Ok(());
        }
        if let Some(session_id) = record.get("session_id").and_then(Value::as_str) {
            self.check_session(session_id)?;
        }
        let Some(turn_id) = self.status.active_turn_id.clone() else {
            if self.pending_turn.is_some() || !self.status.ready {
                self.buffer_record(record.clone());
                return Ok(());
            }
            return self
                .record_tool_coverage_gap(
                    "Claude tool result arrived outside the exact active turn",
                )
                .await;
        };
        if !is_main_thread_user(record) {
            return Ok(());
        }
        // Hook identity tracking deliberately clears its bounded tables when
        // fenced. A legitimate later result cannot consult that erased table.
        if self.tool_use_tracking_fenced {
            return self
                .record_tool_coverage_gap(
                    "Claude tool tracking bound or identity conflict fenced this turn",
                )
                .await;
        }
        let command_id = self.status.active_command_id.clone();
        let mut unknown = false;
        let mut events = Vec::new();
        for result in results {
            let Some((tool, edit_path)) = self.tool_names.get(&result.tool_use_id).cloned() else {
                unknown = true;
                continue;
            };
            if !self.tools_completed.insert(result.tool_use_id.clone()) {
                continue;
            }
            let mut data = json!({
                "command_id": command_id,
                "turn_id": turn_id,
                "item_id": result.tool_use_id,
                "tool": tool,
                "status": tool_result_status(result.is_error),
            });
            if tool == "Bash" {
                data["tool_kind"] = json!("shell");
            }
            if result.is_error != Some(true)
                && let Some(path) = edit_path
            {
                data["changed_paths"] = json!([path]);
            }
            self.scope_turn_command(&mut data);
            if let Some(at) = eliot_plugin::quota::rfc3339_ms(record.get("timestamp")) {
                data["native_at_ms"] = json!(at);
            }
            // Claude's Bash result has no exit code. A false error flag
            // (including the native default) is the success verdict.
            if !result.is_error.unwrap_or(false)
                && let Some(binding) = self.tool_use_turns.get(&result.tool_use_id)
                && binding.shell_cwd_confirmed
                && let Some(cwd) = &binding.shell_cwd
            {
                data["shell_execution_cwd"] = json!(cwd);
            }
            if result.is_error == Some(true) {
                attach_native_error(
                    &mut data,
                    result.failure_output.as_deref(),
                    &SecretPolicy::new(self.secrets.iter().cloned()),
                );
            }
            if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
                self.commit_tool_facts(events).await?;
                return self
                    .record_gap("Claude tool completion exceeded the persisted-event bound")
                    .await;
            }
            let session_id = self.status.session_id.as_deref().unwrap_or_default();
            let native_id = format!(
                "claude:{session_id}:{turn_id}:tool.completed:{}",
                result.tool_use_id
            );
            events.push(NativeEvent {
                kind: "tool.completed".to_owned(),
                native_id,
                data,
                ts: None,
            });
        }
        self.commit_tool_facts(events).await?;
        if unknown {
            self.record_tool_coverage_gap("Claude tool result did not match a known tool use")
                .await?;
        }
        Ok(())
    }

    async fn commit_tool_facts(&mut self, events: Vec<NativeEvent>) -> Result<()> {
        if self.task.is_none()
            && !events.is_empty()
            && let Err(error) = self.stream_source().commit_tool_events(events).await
        {
            if error.failure_where.as_deref() != Some("plugin.events.put") {
                self.stream_source()
                    .note_event_failure(&error, "Claude tool event batch was not confirmed")
                    .await;
            }
            return Err(error);
        }
        Ok(())
    }

    /// Commit the end of a native background task started by a tracked
    /// `run_in_background` call. The task can outlive its turn, so the fact
    /// names the turn that started it.
    pub(super) async fn commit_background_task_end(&mut self, record: &Value) -> Result<()> {
        if record.get("subtype").and_then(Value::as_str) != Some("task_notification") {
            return Ok(());
        }
        let Some(item_id) = record.get("tool_use_id").and_then(Value::as_str) else {
            return Ok(());
        };
        let Some(turn_id) = self.background_tools.remove(item_id) else {
            return Ok(());
        };
        let session_id = self.status.session_id.as_deref().unwrap_or_default();
        let native_id = format!("claude:{session_id}:{turn_id}:tool.background_ended:{item_id}");
        let data = json!({ "turn_id": turn_id, "item_id": item_id });
        self.commit_event("tool.background_ended", native_id, data)
            .await
    }

    /// Drop this turn's tool-name and tool-record tracking. Runs wherever
    /// the id binding clears so a later turn never reuses an earlier
    /// invocation's name or suppresses its own records as duplicates.
    pub(super) fn clear_tool_tracking(&mut self) {
        self.tool_names.clear();
        self.tools_started.clear();
        self.tools_completed.clear();
    }

    async fn record_tool_coverage_gap(&mut self, reason: &str) -> Result<()> {
        if self.tool_coverage_gap_reported {
            return Ok(());
        }
        self.record_coverage_gap(reason, &["tool"]).await?;
        self.tool_coverage_gap_reported = true;
        Ok(())
    }

    /// Keep a bounded, generation-local association from Claude invocation
    /// ids to the exact Eliot turn that supplied their assistant tool-use
    /// blocks. Hook callbacks never fall back to whichever turn is active.
    fn bind_tool_uses(&mut self, record: &Value, turn_id: &str) {
        if self.tool_use_tracking_fenced {
            return;
        }
        let prompt_id = assistant_prompt_id(record);
        for tool_use_id in assistant_tool_use_ids(record) {
            if let Some(existing) = self.tool_use_turns.get(&tool_use_id).cloned() {
                let prompt_conflict = matches!(
                    (existing.prompt_id.as_deref(), prompt_id.as_deref()),
                    (Some(existing), Some(observed)) if existing != observed
                );
                if existing.turn_id != turn_id || prompt_conflict {
                    self.tool_use_turns.clear();
                    self.clear_tool_tracking();
                    self.tool_use_tracking_fenced = true;
                    return;
                }
                if existing.prompt_id.is_none()
                    && let Some(prompt_id) = prompt_id.as_ref()
                    && let Some(existing) = self.tool_use_turns.get_mut(&tool_use_id)
                {
                    existing.prompt_id = Some(prompt_id.clone());
                }
                continue;
            }
            if self.tool_use_turns.len() >= MAX_TOOL_USE_BINDINGS {
                // Preserve exact bindings for callbacks already in flight.
                // Stop admitting new ids; telemetry reports the bounded loss.
                self.tool_use_tracking_fenced = true;
                return;
            }
            self.tool_use_turns.insert(
                tool_use_id,
                ToolUseBinding {
                    turn_id: turn_id.to_owned(),
                    prompt_id: prompt_id.clone(),
                    before_hook_state: HookConsumerState::Available,
                    before_consumer_id: None,
                    after_hook_state: HookConsumerState::Available,
                    after_consumer_id: None,
                    shell_cwd: None,
                    shell_cwd_confirmed: false,
                },
            );
        }
    }
}

fn is_main_thread_assistant(record: &Value) -> bool {
    is_main_thread(record)
}

/// Main-thread `user` records carry this turn's tool results. Subagent
/// text forwarded with `parent_tool_use_id` (see `--forward-subagent-text`)
/// stays out of this turn's tool records, exactly like assistant text.
fn is_main_thread_user(record: &Value) -> bool {
    is_main_thread(record)
}

/// Native verdict for one `tool_result` block: the frame's own `is_error`
/// flag, with an unreported verdict reading as completion. The flag is the
/// only status the stream-json `user` record carries; there is no second
/// native status to preserve.
fn tool_result_status(is_error: Option<bool>) -> &'static str {
    if is_error == Some(true) {
        "error"
    } else {
        "completed"
    }
}

fn assistant_prompt_id(record: &Value) -> Option<String> {
    record
        .get("prompt_id")
        .or_else(|| {
            record
                .get("message")
                .and_then(|message| message.get("prompt_id"))
        })
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .map(ToOwned::to_owned)
}

/// SDKAssistantMessage.error enum, verified against the installed Claude Code
/// 2.1.278 bundle on 2026-11-23. Free text and generic api_error are not evidence.
fn claude_provider_restriction(kind: &str) -> Option<eliot_core::ProviderRestriction> {
    let restriction_kind = match kind {
        "billing_error" => eliot_core::ProviderRestrictionKind::Quota,
        "rate_limit" => eliot_core::ProviderRestrictionKind::RateLimit,
        "authentication_failed" | "oauth_org_not_allowed" | "account_on_hold" => {
            eliot_core::ProviderRestrictionKind::Auth
        }
        _ => return None,
    };
    Some(eliot_core::ProviderRestriction {
        kind: restriction_kind,
        retry_after: None,
        code: Some(kind.to_owned()),
        http_status: None,
    })
}

fn claude_api_failure(kind: &str, text: &str, secrets: &[String]) -> Error {
    use eliot_core::FailureOrigin;
    if kind == "billing_error" {
        return Error::provider(
            eliot_core::ProviderRestrictionKind::Quota,
            "plugin.claude.turn",
            "assistant.error upstream billing/quota refusal",
        );
    }
    let (code, origin, evidence) = match kind {
        "authentication_failed" => (
            ErrorCode::AuthenticationFailed,
            FailureOrigin::Provider,
            "assistant.error upstream authentication refusal",
        ),
        "oauth_org_not_allowed" => (
            ErrorCode::OauthOrgNotAllowed,
            FailureOrigin::Provider,
            "assistant.error upstream authentication refusal",
        ),
        "account_on_hold" => (
            ErrorCode::AccountOnHold,
            FailureOrigin::Provider,
            "assistant.error upstream authentication refusal",
        ),
        "rate_limit" => (
            ErrorCode::RateLimit,
            FailureOrigin::Provider,
            "assistant.error upstream rate/capacity refusal",
        ),
        "overloaded" => (
            ErrorCode::Overloaded,
            FailureOrigin::Provider,
            "assistant.error upstream rate/capacity refusal",
        ),
        "model_not_found" => (
            ErrorCode::ModelNotFound,
            FailureOrigin::Provider,
            "assistant.error upstream model refusal",
        ),
        "server_error" => (
            ErrorCode::ServerError,
            FailureOrigin::Provider,
            "assistant.error upstream server failure",
        ),
        "cloud_credential_error" => (
            ErrorCode::CloudCredentialError,
            FailureOrigin::Environment,
            "local AWS or Google credential acquisition failed before an upstream request",
        ),
        "invalid_request" => (
            ErrorCode::InvalidRequest,
            FailureOrigin::Harness,
            "native refusal without structured upstream evidence",
        ),
        "max_output_tokens" => (
            ErrorCode::MaxOutputTokens,
            FailureOrigin::Harness,
            "native refusal without structured upstream evidence",
        ),
        "api_error" => (
            ErrorCode::ApiError,
            FailureOrigin::Unknown,
            "assistant.error reported an unclassified API error",
        ),
        _ => {
            return Error::new(
                ErrorCode::Unknown,
                "assistant reported an unclassified API error",
            )
            .with_origin(
                FailureOrigin::Unknown,
                format!("unclassified assistant API kind: {kind}"),
            )
            .sanitized(&SecretPolicy::new(secrets.iter().cloned()));
        }
    };
    let message = if is_blank_native_text(text) {
        kind.to_owned()
    } else {
        format!("{kind}: {}", text.trim())
    };
    Error::new(code, message).with_origin(origin, evidence)
}

use super::super::hooks::{
    HookToolFacts, hook_callback_response_fits, hook_deadline, hook_tool_facts,
};
use super::{Control, EventProcessor, HookConsumerState, HookPoint, PendingHookCallback};
use crate::native::ClaudeClient;
use crate::native::types::{ControlCancelRequest, HookCallbackBody, HookCallbackResponse};
use eliot_core::limits::MAX_TOOL_COMMAND_BYTES;
use eliot_core::{
    ContextItem, ContextOutcome, Error, ErrorCode, InjectPoint, Result, SecretPolicy,
};
use eliot_plugin::protocol::{HookEvent, HookResponse};
use eliot_plugin::session::{native_no_write, with_claimed_context};
use serde_json::{Value, json};
use std::path::Path;
use tokio::time::Instant;

const MAX_PENDING_HOOKS: usize = 16;

impl EventProcessor {
    pub(super) async fn observe_hook_callback(&mut self, record: &Value) -> Result<()> {
        if self.stop_drain.is_drained() || self.stop_drain.is_planned() || self.closed {
            return Ok(());
        }
        let request_id = record
            .get("request_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Claude hook_callback omitted its exact native request id",
                )
            })?;
        if self.cancelled_hook_requests.contains(request_id) {
            return Ok(());
        }
        if self.pending_hooks.contains_key(request_id) {
            return Ok(());
        }
        let body = record
            .get("request")
            .cloned()
            .and_then(|request| serde_json::from_value::<HookCallbackBody>(request).ok());
        let deadline = hook_deadline(body.as_ref().and_then(|body| body.deadline_ms));
        let Some(native) = self.native.clone() else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude hook_callback arrived before the native session was ready",
            ));
        };
        let Some(body) = body else {
            return self.write_hook_pass(&native, request_id, deadline).await;
        };
        let hook = match body.input.get("hook_event_name").and_then(Value::as_str) {
            Some("PreToolUse") => HookPoint::BeforeTool,
            Some("PostToolUse") => HookPoint::AfterTool { succeeded: true },
            Some("PostToolUseFailure") => HookPoint::AfterTool { succeeded: false },
            _ => return self.write_hook_pass(&native, request_id, deadline).await,
        };
        if body.subtype != "hook_callback"
            || body.callback_id != self.hook_callback_id
            || body
                .input
                .get("agent_id")
                .is_some_and(|value| !value.is_null())
            || body
                .input
                .get("parent_tool_use_id")
                .is_some_and(|value| !value.is_null())
        {
            return self.write_hook_pass(&native, request_id, deadline).await;
        }
        let input_tool_use_id = body
            .input
            .get("tool_use_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty());
        let outer_tool_use_id = body
            .tool_use_id
            .as_deref()
            .filter(|id| !id.trim().is_empty());
        let tool_use_id = match (input_tool_use_id, outer_tool_use_id) {
            (Some(input), Some(outer)) if input == outer => input.to_owned(),
            (Some(input), None) => input.to_owned(),
            (None, Some(outer)) => outer.to_owned(),
            _ => return self.write_hook_pass(&native, request_id, deadline).await,
        };
        let input_prompt_id = body
            .input
            .get("prompt_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty());
        let Some(binding) = self.tool_use_turns.get(&tool_use_id).cloned() else {
            return self.write_hook_pass(&native, request_id, deadline).await;
        };
        if binding.hook_state(hook) != HookConsumerState::Available {
            return self.write_hook_pass(&native, request_id, deadline).await;
        }
        if let (Some(input_prompt_id), Some(assistant_prompt_id)) =
            (input_prompt_id, binding.prompt_id.as_deref())
            && input_prompt_id != assistant_prompt_id
        {
            self.finish_available_tool_use_hook(&tool_use_id, hook);
            return self.write_hook_pass(&native, request_id, deadline).await;
        }
        let turn_id = binding.turn_id.clone();
        if self.status.active_turn_id.as_deref() != Some(turn_id.as_str())
            || !self.status.ready
            || self.status.failure.is_some()
            || self.status.stopped
        {
            self.finish_available_tool_use_hook(&tool_use_id, hook);
            return self.write_hook_pass(&native, request_id, deadline).await;
        }
        if self.pending_hooks.len() >= MAX_PENDING_HOOKS {
            self.finish_available_tool_use_hook(&tool_use_id, hook);
            return self.write_hook_pass(&native, request_id, deadline).await;
        }
        let control_actor = self.control_actor.clone();
        let consumer_id = ulid::Ulid::generate().to_string();
        // Bounded progress diagnostics from the native hook input only. The
        // matched invocation id is already proven above; the name, operation
        // and path are optional and stay absent when the hook omits them.
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        let shell_cwd = body.input.get("cwd").and_then(Value::as_str).filter(|cwd| {
            body.input["tool_name"].as_str() == Some("Bash")
                && self
                    .tool_names
                    .get(&tool_use_id)
                    .is_some_and(|(name, _)| name == "Bash")
                && cwd.len() <= MAX_TOOL_COMMAND_BYTES
                && Path::new(cwd).is_absolute()
                && !cwd.chars().any(char::is_control)
                && policy.redact_text(cwd) == *cwd
        });
        let tool = hook_tool_facts(
            &body.input,
            &tool_use_id,
            &self.workspace,
            &policy,
            matches!(hook, HookPoint::AfterTool { succeeded: true }),
        );
        let event = HookEvent {
            hook: hook.event_name().to_owned(),
            turn_id: turn_id.clone(),
            consumer_id: consumer_id.clone(),
        };
        let mut params = match serde_json::to_value(event) {
            Ok(params) => params,
            Err(_) => {
                self.finish_available_tool_use_hook(&tool_use_id, hook);
                return self.write_hook_pass(&native, request_id, deadline).await;
            }
        };
        let Some(params_object) = params.as_object_mut() else {
            self.finish_available_tool_use_hook(&tool_use_id, hook);
            return self.write_hook_pass(&native, request_id, deadline).await;
        };
        // This private IPC envelope field is stripped by the host before the
        // shared HookEvent DTO is decoded. It never enters native input or
        // persisted event data.
        params_object.insert(
            "credential".to_owned(),
            Value::String(self.credential.clone()),
        );
        if let Some(binding) = self.tool_use_turns.get_mut(&tool_use_id) {
            // The start callback corroborates the completion-time shell cwd.
            match hook {
                HookPoint::BeforeTool => binding.shell_cwd = shell_cwd.map(str::to_owned),
                HookPoint::AfterTool { succeeded } => {
                    binding.shell_cwd_confirmed = succeeded
                        && shell_cwd.is_some()
                        && binding.shell_cwd.as_deref() == shell_cwd;
                }
            }
            binding.start_hook(hook, consumer_id.clone());
        } else {
            return self.write_hook_pass(&native, request_id, deadline).await;
        }
        let host = self.host.clone();
        let callback_request_id = request_id.to_owned();
        let callback_consumer_id = consumer_id.clone();
        let callback_deadline = deadline;
        let task = tokio::spawn(async move {
            let result = match host.call("hook.event", params, callback_deadline).await {
                Ok(response) => serde_json::from_value::<HookResponse>(response)
                    .map(|response| response.context)
                    .map_err(|_| {
                        Error::new(ErrorCode::Invalid, "Claude hook response was malformed")
                    }),
                Err(error) => Err(error),
            };
            control_actor
                .deliver(Control::HookResponseReady {
                    request_id: callback_request_id,
                    consumer_id: callback_consumer_id,
                    result,
                })
                .await;
        });
        self.pending_hooks.insert(
            request_id.to_owned(),
            PendingHookCallback {
                generation: self.generation,
                hook,
                turn_id,
                tool_use_id,
                consumer_id,
                tool,
                deadline,
                native,
                task,
            },
        );
        Ok(())
    }

    pub(super) async fn finish_hook_callback(
        &mut self,
        request_id: &str,
        expected_consumer_id: &str,
        result: Result<Vec<ContextItem>>,
    ) -> Result<()> {
        let Some(pending) = self
            .pending_hooks
            .get(request_id)
            .filter(|pending| pending.consumer_id == expected_consumer_id)
        else {
            return Ok(());
        };
        let native = pending.native.clone();
        let deadline = pending.deadline;
        let tool_use_id = pending.tool_use_id.clone();
        let consumer_id = pending.consumer_id.clone();
        let hook = pending.hook;
        let context = match result {
            Ok(context) => context,
            Err(_) => {
                self.pending_hooks.remove(request_id);
                self.finish_tool_use_hook(&tool_use_id, hook, &consumer_id);
                return self.write_hook_pass(&native, request_id, deadline).await;
            }
        };
        if context.is_empty() {
            return self
                .finish_hook_pass(
                    request_id,
                    &native,
                    deadline,
                    hook,
                    &tool_use_id,
                    &consumer_id,
                )
                .await;
        }
        let context_text = match with_claimed_context("", &context, "Claude") {
            Ok(text) => text.strip_suffix("\n\n").unwrap_or(&text).to_owned(),
            Err(_) => {
                self.pending_hooks.remove(request_id);
                self.finish_tool_use_hook(&tool_use_id, hook, &consumer_id);
                return self.write_hook_pass(&native, request_id, deadline).await;
            }
        };
        let response = HookCallbackResponse::with_context(hook.native_event_name(), context_text);
        if !hook_callback_response_fits(request_id, &response) {
            self.pending_hooks.remove(request_id);
            self.finish_tool_use_hook(&tool_use_id, hook, &consumer_id);
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Claude hook context exceeds the 1 MiB encoded response bound",
            ));
        }
        // Recheck the monotonic deadline, cancellation (pending-map membership),
        // generation and exact invocation-to-turn binding immediately before
        // the only native write that can carry additionalContext.
        if !self.hook_callback_is_live(request_id) {
            self.pending_hooks.remove(request_id);
            self.finish_tool_use_hook(&tool_use_id, hook, &consumer_id);
            return self.write_hook_pass(&native, request_id, deadline).await;
        }
        match native
            .respond_hook_callback(request_id, response, deadline)
            .await
        {
            Ok(()) => {}
            Err(error) if native_no_write(error.code.as_str()) => {
                self.pending_hooks.remove(request_id);
                self.finish_tool_use_hook(&tool_use_id, hook, &consumer_id);
                return self.write_hook_pass(&native, request_id, deadline).await;
            }
            Err(_) => {
                self.pending_hooks.remove(request_id);
                self.finish_tool_use_hook(&tool_use_id, hook, &consumer_id);
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Claude hook response write outcome is unknown",
                ));
            }
        }
        let Some(pending) = self.pending_hooks.remove(request_id) else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude hook binding disappeared after the native response write",
            ));
        };
        if !self.hook_context_was_claimed(&context, &pending) {
            self.finish_tool_use_hook(&pending.tool_use_id, pending.hook, &pending.consumer_id);
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude hook context was written without an exact live binding",
            ));
        }
        self.finish_tool_use_hook(&pending.tool_use_id, pending.hook, &pending.consumer_id);
        let Some(session_id) = self.status.session_id.as_deref() else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude session identity disappeared after the hook response write",
            ));
        };
        let outcome = ContextOutcome {
            mechanism: format!(
                "claude.{}.additionalContext",
                pending.hook.native_event_name()
            ),
            application_point: InjectPoint::TurnSafePoint,
            consumer_id: pending.consumer_id.clone(),
        };
        let context_outcome = serde_json::to_value(outcome).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Claude context outcome could not be encoded",
            )
        })?;
        let mut data = json!({
            "turn_id": pending.turn_id,
            "consumer_id": pending.consumer_id,
            "context_outcome": context_outcome,
        });
        pending.tool.attach(&mut data);
        let native_id = format!(
            "claude:{session_id}:{}:{}:{}",
            pending.turn_id,
            pending.hook.event_kind(),
            pending.consumer_id
        );
        self.commit_event(pending.hook.event_kind(), native_id, data)
            .await
    }

    /// The pass path for a hook that selected no context: write the empty
    /// response and commit the empty receipt.
    async fn finish_hook_pass(
        &mut self,
        request_id: &str,
        native: &ClaudeClient,
        deadline: Instant,
        hook: HookPoint,
        tool_use_id: &str,
        consumer_id: &str,
    ) -> Result<()> {
        if !self.hook_callback_is_live(request_id) {
            self.pending_hooks.remove(request_id);
            self.finish_tool_use_hook(tool_use_id, hook, consumer_id);
            return self.write_hook_pass(native, request_id, deadline).await;
        }
        match native
            .respond_hook_callback(request_id, HookCallbackResponse::default(), deadline)
            .await
        {
            Ok(()) => {}
            Err(error) if native_no_write(error.code.as_str()) => {
                self.pending_hooks.remove(request_id);
                self.finish_tool_use_hook(tool_use_id, hook, consumer_id);
                return Ok(());
            }
            Err(_) => {
                self.pending_hooks.remove(request_id);
                self.finish_tool_use_hook(tool_use_id, hook, consumer_id);
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Claude hook pass response write outcome is unknown",
                ));
            }
        }
        let Some(pending) = self.pending_hooks.remove(request_id) else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude hook binding disappeared after the native pass write",
            ));
        };
        if !self.hook_empty_selection_was_claimed(&pending) {
            self.finish_tool_use_hook(&pending.tool_use_id, pending.hook, &pending.consumer_id);
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude empty hook selection lost its exact callback binding",
            ));
        }
        self.finish_tool_use_hook(&pending.tool_use_id, pending.hook, &pending.consumer_id);
        self.commit_empty_hook_event(
            pending.hook,
            pending.turn_id,
            pending.consumer_id,
            &pending.tool,
        )
        .await
    }

    fn hook_callback_is_live(&self, request_id: &str) -> bool {
        let Some(pending) = self.pending_hooks.get(request_id) else {
            return false;
        };
        Instant::now() < pending.deadline
            && pending.generation == self.generation
            && self.status.active_turn_id.as_deref() == Some(pending.turn_id.as_str())
            && self.status.failure.is_none()
            && !self.status.stopped
            && self
                .tool_use_turns
                .get(&pending.tool_use_id)
                .is_some_and(|binding| {
                    binding.turn_id == pending.turn_id
                        && binding.hook_state(pending.hook) == HookConsumerState::InFlight
                        && binding.is_active_consumer(pending.hook, &pending.consumer_id)
                })
    }

    fn hook_context_was_claimed(
        &self,
        context: &[ContextItem],
        pending: &PendingHookCallback,
    ) -> bool {
        !context.is_empty()
            && pending.generation == self.generation
            && self
                .tool_use_turns
                .get(&pending.tool_use_id)
                .is_some_and(|binding| {
                    binding.turn_id == pending.turn_id
                        && binding.hook_state(pending.hook) == HookConsumerState::InFlight
                        && binding.is_active_consumer(pending.hook, &pending.consumer_id)
                })
            && pending.consumer_id.trim() != ""
    }

    fn hook_empty_selection_was_claimed(&self, pending: &PendingHookCallback) -> bool {
        pending.generation == self.generation
            && self.status.active_turn_id.as_deref() == Some(pending.turn_id.as_str())
            && self.status.failure.is_none()
            && !self.status.stopped
            && self
                .tool_use_turns
                .get(&pending.tool_use_id)
                .is_some_and(|binding| {
                    binding.turn_id == pending.turn_id
                        && binding.hook_state(pending.hook) == HookConsumerState::InFlight
                        && binding.is_active_consumer(pending.hook, &pending.consumer_id)
                })
            && !pending.consumer_id.trim().is_empty()
    }

    async fn commit_empty_hook_event(
        &mut self,
        hook: HookPoint,
        turn_id: String,
        consumer_id: String,
        tool: &HookToolFacts,
    ) -> Result<()> {
        let kind = if matches!(hook, HookPoint::AfterTool { .. }) {
            self.empty_after_tool_hooks = self.empty_after_tool_hooks.saturating_add(1);
            if !tool.has_edit() {
                return Ok(());
            }
            "tool.file.edited"
        } else {
            hook.event_kind()
        };
        let Some(session_id) = self.status.session_id.as_deref() else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude session identity disappeared after the native pass write",
            ));
        };
        let mut data = json!({
            "turn_id": turn_id,
            "consumer_id": consumer_id,
        });
        tool.attach(&mut data);
        let native_id = format!("claude:{session_id}:{turn_id}:{}:{consumer_id}", kind);
        self.commit_event(kind, native_id, data).await
    }

    fn finish_tool_use_hook(&mut self, tool_use_id: &str, hook: HookPoint, consumer_id: &str) {
        if let Some(binding) = self.tool_use_turns.get_mut(tool_use_id) {
            binding.finish_hook(hook, consumer_id);
        }
    }

    fn finish_available_tool_use_hook(&mut self, tool_use_id: &str, hook: HookPoint) {
        if let Some(binding) = self.tool_use_turns.get_mut(tool_use_id) {
            binding.finish_available_hook(hook);
        }
    }

    async fn write_hook_pass(
        &self,
        native: &ClaudeClient,
        request_id: &str,
        deadline: Instant,
    ) -> Result<()> {
        if Instant::now() >= deadline {
            return Ok(());
        }
        match native
            .respond_hook_callback(request_id, HookCallbackResponse::default(), deadline)
            .await
        {
            Ok(()) => Ok(()),
            Err(error) if native_no_write(error.code.as_str()) => Ok(()),
            Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                "Claude hook pass response outcome is unknown",
            )),
        }
    }

    pub(super) fn cancel_hook_callback(&mut self, record: &Value) {
        let Ok(cancel) = serde_json::from_value::<ControlCancelRequest>(record.clone()) else {
            return;
        };
        if cancel.kind != "control_cancel_request" || cancel.request_id.trim().is_empty() {
            return;
        }
        if !self.stop_drain.is_drained()
            && !self.stop_drain.is_planned()
            && (self.status.active_turn_id.is_some() || self.pending_turn.is_some())
        {
            self.cancelled_hook_requests
                .insert(cancel.request_id.clone());
        }
        self.remove_buffered_hook_callback(&cancel.request_id);
        if let Some(pending) = self.pending_hooks.remove(&cancel.request_id) {
            pending.task.abort();
            self.finish_tool_use_hook(&pending.tool_use_id, pending.hook, &pending.consumer_id);
        }
    }

    fn remove_buffered_hook_callback(&mut self, request_id: &str) {
        self.buffer.retain(|record| {
            let request = record.get("request");
            let cancelled = record.get("type").and_then(Value::as_str) == Some("control_request")
                && record.get("request_id").and_then(Value::as_str) == Some(request_id)
                && request
                    .and_then(|request| request.get("subtype"))
                    .and_then(Value::as_str)
                    == Some("hook_callback");
            !cancelled
        });
    }

    pub(super) fn cancel_hook_callbacks_for_turn(&mut self, turn_id: &str) {
        let request_ids: Vec<String> = self
            .pending_hooks
            .iter()
            .filter(|(_, pending)| pending.turn_id == turn_id)
            .map(|(request_id, _)| request_id.clone())
            .collect();
        for request_id in request_ids {
            if let Some(pending) = self.pending_hooks.remove(&request_id) {
                pending.task.abort();
                self.finish_tool_use_hook(&pending.tool_use_id, pending.hook, &pending.consumer_id);
            }
        }
    }

    pub(super) fn cancel_all_hook_callbacks(&mut self) {
        let pending_hooks = std::mem::take(&mut self.pending_hooks);
        for pending in pending_hooks.into_values() {
            pending.task.abort();
            self.finish_tool_use_hook(&pending.tool_use_id, pending.hook, &pending.consumer_id);
        }
        self.cancelled_hook_requests.clear();
    }
}

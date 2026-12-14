use super::{
    CompactEnd, EventProcessor, PendingRateLimitEvent, PendingTurn, SkillPluginLoad, TurnOutcome,
    is_main_thread,
};
use crate::native::ClaudeClient;
use crate::native::types::{CommandLifecycle, InitMcpServer, init_mcp_servers};
use eliot_core::limits::MAX_COMMAND_ID_BYTES;
use eliot_core::{ContextItem, Error, ErrorCode, Result, SecretPolicy};
use eliot_plugin::session::next_input_outcomes;
use eliot_plugin::usage::FirstCallUsage;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

impl EventProcessor {
    pub(super) async fn ready(
        &mut self,
        native_scope: String,
        session_id: String,
        effective: Value,
        native: ClaudeClient,
    ) -> Result<()> {
        if self.status.ready || session_id.trim().is_empty() || !effective.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude readiness requires one exact session and effective settings",
            ));
        }
        if self
            .status
            .session_id
            .as_deref()
            .is_some_and(|observed| observed != session_id)
        {
            self.record_gap("Claude stream announced a different session than the minted id")
                .await?;
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Claude session identity did not match its minted session id",
            ));
        }
        if self.writes_blocked {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude event source acknowledgement is unresolved",
            ));
        }
        if let Some(failure) = self.status.failure.clone() {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("Claude event source failed before readiness: {failure}"),
            ));
        }
        self.native = Some(native);
        self.status.session_id = Some(session_id.clone());
        let native_id = format!("claude:{session_id}:session.ready");
        self.commit_event(
            "session.ready",
            native_id,
            json!({
                "native_scope": native_scope,
                "native_ref": session_id,
                "effective": effective,
            }),
        )
        .await?;
        self.status.ready = true;
        if self.status.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude event source is incomplete before readiness",
            ));
        }
        self.flush_buffer().await?;
        if self.status.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude event stream has an unresolved gap",
            ));
        }
        Ok(())
    }

    pub(super) fn register_turn(
        &mut self,
        command_id: String,
        turn_id: String,
        outcome: oneshot::Sender<TurnOutcome>,
    ) -> Result<()> {
        if !self.status.ready
            || self.status.session_id.is_none()
            || command_id.trim().is_empty()
            || turn_id.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude turn association requires a ready exact session and turn",
            ));
        }
        if (self.status.active_turn_id.is_some() && !self.status.native_unbound)
            || self.pending_turn.is_some()
        {
            return Err(Error::new(
                ErrorCode::Busy,
                "Claude already has an associated active turn",
            ));
        }
        if self.writes_blocked {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude event source acknowledgement is unresolved",
            ));
        }
        if self.status.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude event source has an unresolved gap",
            ));
        }
        if self.status.wake_cancel_pending {
            return Err(Error::new(
                ErrorCode::WakeCancelPending,
                "Claude is cancelling a guarded native wake",
            ));
        }
        self.pending_turn = Some(PendingTurn {
            command_id,
            turn_id,
            overlaps_native: self.status.native_unbound || self.status.background_continuation,
            context: Vec::new(),
            outcome: Some(outcome),
        });
        Ok(())
    }

    pub(super) fn cancel_turn(&mut self, command_id: &str) {
        let pending_matches = self
            .pending_turn
            .as_ref()
            .is_some_and(|pending| pending.command_id == command_id);
        if pending_matches {
            // The input was proven never dispatched, so no lifecycle for its
            // turn can ever arrive; dropping the waiter unwedges the session.
            // The caller already answered, so the dropped outcome is unheard.
            self.pending_turn = None;
            self.cancelled_hook_requests.clear();
        }
    }

    /// Track one compact-verb input identity before its stdin write.
    /// Single-flight: while a compact owns the gate no second compact
    /// may register, so every tracked identity belongs to a settled or
    /// running compact and late echoes still match.
    pub(super) fn begin_compact(&mut self, uuid: String) -> Result<()> {
        self.status.begin_compact(uuid.clone())?;
        self.compact_inputs.insert(uuid);
        Ok(())
    }

    pub(super) fn end_compact(&mut self, uuid: &str, end: CompactEnd) {
        self.status.end_compact(uuid, end);
        if matches!(end, CompactEnd::NotDispatched) {
            self.compact_inputs.remove(uuid);
        }
    }

    /// Keep an SDKRateLimitEvent tied to its exact session and active turn;
    /// it contributes to the provider fact only if that turn later fails.
    pub(super) async fn observe_rate_limit_event(&mut self, record: &Value) -> Result<()> {
        let Some(session_id) = record.get("session_id").and_then(Value::as_str) else {
            return Ok(());
        };
        self.check_session(session_id)?;
        let (Some(turn_id), Some(rate_limit_info)) = (
            self.status.active_turn_id.clone(),
            record.get("rate_limit_info"),
        ) else {
            return Ok(());
        };
        let Some(status) = rate_limit_info.get("status").and_then(Value::as_str) else {
            return Ok(());
        };
        match status {
            "rejected" => {
                let previous_reset = self
                    .native_rate_limit_event
                    .as_ref()
                    .filter(|event| event.session_id == session_id && event.turn_id == turn_id)
                    .and_then(|event| event.retry_after);
                let retry_after = rate_limit_info
                    .get("resetsAt")
                    .and_then(Value::as_i64)
                    .filter(|resets_at| *resets_at >= 0)
                    .map(|resets_at| resets_at.saturating_mul(1_000))
                    .max(previous_reset);
                self.native_rate_limit_event = Some(PendingRateLimitEvent {
                    session_id: session_id.to_owned(),
                    turn_id,
                    retry_after,
                });
            }
            "allowed" | "allowed_warning" => {
                if self
                    .native_rate_limit_event
                    .as_ref()
                    .is_some_and(|event| event.session_id == session_id && event.turn_id == turn_id)
                {
                    self.native_rate_limit_event = None;
                }
            }
            _ => {
                self.record_unclassified("claude.rate_limit_info.status", status)
                    .await?;
            }
        }
        Ok(())
    }

    /// Every `system` line naming a session must name the exact minted id,
    /// whether it is a pre-input SessionStart hook or a post-input init.
    pub(super) async fn observe_system(&mut self, record: &Value) -> Result<()> {
        let Some(session_id) = record.get("session_id").and_then(Value::as_str) else {
            return Ok(());
        };
        if session_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeProtocol,
                "Claude system record carried an empty session id",
            ));
        }
        if let Some(observed) = self.status.session_id.as_deref() {
            if observed != session_id {
                self.record_gap("Claude stream announced a second session in one Agent generation")
                    .await?;
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Claude system record did not belong to the owned session",
                ));
            }
            self.commit_background_task_end(record).await?;
            self.observe_task_boundary(record).await?;
            self.retain_init_readbacks(record, session_id);
            return self.observe_compaction_boundary(record, session_id).await;
        }
        if self.status.ready {
            // Ready without a session id cannot happen; treat it as unknown.
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude session identity is unresolved",
            ));
        }
        self.status.session_id = Some(session_id.to_owned());
        self.retain_init_readbacks(record, session_id);
        self.observe_compaction_boundary(record, session_id).await
    }

    async fn observe_compaction_boundary(
        &mut self,
        record: &Value,
        session_id: &str,
    ) -> Result<()> {
        if record.get("subtype").and_then(Value::as_str) != Some("compact_boundary") {
            return Ok(());
        }
        let Some(native_event_id) = record
            .get("uuid")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
        else {
            self.record_gap("Claude compact boundary omitted its native event id")
                .await?;
            return Ok(());
        };
        let native_id = format!("claude:{session_id}:{native_event_id}:session.context.compacted");
        if native_id.len() > MAX_COMMAND_ID_BYTES {
            self.record_gap("Claude compact boundary native event id exceeded its bound")
                .await?;
            return Ok(());
        }
        let mut data = json!({});
        let trigger = record
            .pointer("/compact_metadata/trigger")
            .or_else(|| record.pointer("/compactMetadata/trigger"))
            .and_then(Value::as_str);
        if let Some(trigger @ ("manual" | "auto")) = trigger {
            data["trigger"] = json!(trigger);
        }
        let mut manual_turn = None;
        if !self.status.source_unknown
            && !self.writes_blocked
            && let Some(turn_id) = self.status.active_turn_id.as_deref()
        {
            data["turn_id"] = Value::String(turn_id.to_owned());
            if trigger == Some("manual") {
                manual_turn = Some(turn_id.to_owned());
            }
        }
        self.commit_event("session.context.compacted", native_id, data)
            .await?;
        // Auto and child boundaries remain events, not manual receipts.
        // Omitted trigger is allowed by older native records.
        if is_manual_compact_boundary(record) {
            self.status.note_compact_boundary(native_event_id);
        }
        self.publish_now();
        if let Some(turn_id) = manual_turn {
            self.manual_compaction_turn = Some(turn_id);
        }
        Ok(())
    }

    /// Claude can announce a background notification before the foreground
    /// result. Only the next init consumes that notification and can prove an
    /// autonomous start when it names no input.
    async fn observe_task_boundary(&mut self, record: &Value) -> Result<()> {
        let subtype = record.get("subtype").and_then(Value::as_str);
        if subtype == Some("task_notification") {
            self.status.background_continuation = true;
            if let Some(pending) = self.pending_turn.as_mut() {
                pending.overlaps_native = true;
            }
        } else if subtype == Some("init") {
            let notified = std::mem::take(&mut self.status.background_continuation);
            let names_input = record
                .get("user_message_uuids")
                .and_then(Value::as_array)
                .is_some_and(|uuids| !uuids.is_empty());
            if notified
                && !names_input
                && self.status.active_turn_id.is_none()
                && self.status.ready
                && !self.stop_drain.is_planned()
            {
                self.start_native_turn(record).await?;
            }
        }
        Ok(())
    }

    /// Commit a turn Claude started by itself. Its id is the native init
    /// record's UUID; it has no command until a send merges into it.
    async fn start_native_turn(&mut self, record: &Value) -> Result<()> {
        let Some(turn_id) = record
            .get("uuid")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty() && id.len() <= 128)
            .map(str::to_owned)
        else {
            return self
                .record_coverage_gap(
                    "Claude self-started turn omitted its native id",
                    &["message", "tool"],
                )
                .await;
        };
        self.status.active_turn_id = Some(turn_id.clone());
        self.status.native_unbound = true;
        self.active_input = None;
        self.latest_context_message = None;
        self.first_call_usage = FirstCallUsage::default();
        self.native_failure = None;
        self.native_provider_restriction = None;
        self.native_rate_limit_event = None;
        self.final_text = None;
        self.empty_after_tool_hooks = 0;
        let session_id = self.status.session_id.as_deref().unwrap_or_default();
        let native_id = format!("claude:{session_id}:{turn_id}:turn.started");
        let cancel = self
            .stream_source()
            .commit_native_wake(native_id, &turn_id, "task-notification")
            .await?;
        self.status.wake_cancel_pending = cancel.is_some();
        self.publish_now();
        if cancel.is_some() {
            let native = self.native.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "Claude wake cancellation lost its native client",
                )
            })?;
            let deadline = Instant::now() + Duration::from_secs(5);
            if let Err(error) = native.control("interrupt", json!({}), deadline).await {
                let _ = native
                    .shutdown_input(Instant::now() + Duration::from_secs(5))
                    .await;
                return Err(error);
            }
            self.interrupted_turn = Some(turn_id);
        }
        Ok(())
    }

    /// Facts of a self-started turn with no bound send name no command.
    pub(super) fn scope_turn_command(&self, data: &mut Value) {
        if self.status.active_command_id.is_none()
            && let Some(fields) = data.as_object_mut()
        {
            fields.remove("command_id");
        }
    }

    /// Observe the owned native init, not merely the supplied plugin dir.
    /// The existing MCP projection still requires an actual inventory.
    fn retain_init_readbacks(&mut self, record: &Value, session_id: &str) {
        if record.get("subtype").and_then(Value::as_str) != Some("init") {
            return;
        }
        if session_id == self.expected_session_id && is_main_thread(record) {
            self.status.eliot_skill_plugin_load =
                observe_skill_plugin(record, &self.skill_plugin_dirs);
        }
        let Some(servers) = init_mcp_servers(record) else {
            return;
        };
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        let redacted = servers
            .into_iter()
            .map(|server| InitMcpServer {
                name: policy.redact_text(&server.name),
                status: policy.redact_text(&server.status),
            })
            .collect::<Vec<_>>();
        if redacted
            .iter()
            .any(|server| server.name.trim().is_empty() || server.status.trim().is_empty())
        {
            return;
        }
        self.init_mcp_servers = Some(redacted);
    }

    pub(super) async fn observe_lifecycle(&mut self, record: &Value) -> Result<()> {
        let parsed: CommandLifecycle = serde_json::from_value(record.clone()).map_err(|_| {
            Error::new(
                ErrorCode::NativeProtocol,
                "Claude command_lifecycle did not match its envelope",
            )
        })?;
        if parsed.command_uuid.trim().is_empty() || parsed.state.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeProtocol,
                "Claude command_lifecycle omitted its turn association",
            ));
        }
        if self.compact_inputs.contains(parsed.command_uuid.as_str()) {
            // The compact verb's own input echoes here: tracked in memory
            // like Codex compaction progress, never a turn. The committed
            // boundary is the compaction evidence; this echo starts nothing.
            return Ok(());
        }
        let matches_observed_turn = self
            .pending_turn
            .as_ref()
            .is_some_and(|pending| pending.turn_id == parsed.command_uuid)
            || self.status.active_turn_id.as_deref() == Some(parsed.command_uuid.as_str())
            || self.active_input.as_deref() == Some(parsed.command_uuid.as_str())
            || self.last_input.as_deref() == Some(parsed.command_uuid.as_str())
            || self
                .status
                .last_turn
                .as_ref()
                .is_some_and(|last| last.turn_id == parsed.command_uuid);
        if !matches_observed_turn {
            return self
                .record_gap("Claude lifecycle did not match the exact submitted turn")
                .await;
        }
        let state = crate::native::types::CommandLifecycleState::from_native(&parsed.state);
        if state == crate::native::types::CommandLifecycleState::Other {
            self.record_unclassified("claude.command_lifecycle.state", &parsed.state)
                .await?;
        }
        if let Some(pending) = self.pending_turn.as_ref()
            && pending.turn_id == parsed.command_uuid
        {
            // A queued frame can follow the native result. Queue admission
            // alone cannot start a new turn after that result.
            if state == crate::native::types::CommandLifecycleState::Queued
                && pending.overlaps_native
                && !self.status.native_unbound
            {
                return Ok(());
            }
            return self.settle_pending_lifecycle(state).await;
        }
        if self.status.active_turn_id.as_deref() == Some(parsed.command_uuid.as_str()) {
            if state == crate::native::types::CommandLifecycleState::Cancelled {
                return self.complete_cancelled_turn().await;
            }
            return Ok(());
        }
        if self.active_input.as_deref() == Some(parsed.command_uuid.as_str()) {
            // A merged input Claude dropped: the running native turn still
            // ends with its own result, unless that result already arrived.
            if state == crate::native::types::CommandLifecycleState::Cancelled {
                self.active_input = None;
                if self.native_prefix_ended {
                    return self.complete_cancelled_turn().await;
                }
            }
            return Ok(());
        }
        if self.last_input.as_deref() == Some(parsed.command_uuid.as_str())
            || self
                .status
                .last_turn
                .as_ref()
                .is_some_and(|last| last.turn_id == parsed.command_uuid)
        {
            return Ok(());
        }
        self.record_gap("Claude lifecycle did not match the exact submitted turn")
            .await
    }

    pub(super) async fn settle_pending_lifecycle(
        &mut self,
        state: crate::native::types::CommandLifecycleState,
    ) -> Result<()> {
        let Some(pending) = self.pending_turn.take() else {
            return Ok(());
        };
        let PendingTurn {
            command_id,
            turn_id,
            context,
            outcome,
            ..
        } = pending;
        let settle = |outcome: Option<oneshot::Sender<TurnOutcome>>, settled: TurnOutcome| {
            if let Some(sender) = outcome {
                let _ = sender.send(settled);
            }
        };
        match state {
            crate::native::types::CommandLifecycleState::Queued
            | crate::native::types::CommandLifecycleState::Started => {
                if self.writes_blocked {
                    settle(
                        outcome,
                        TurnOutcome::Unknown(
                            "Claude event source acknowledgement is unresolved".to_owned(),
                        ),
                    );
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Claude event source acknowledgement is unresolved",
                    ));
                }
                if self.status.native_unbound
                    && let Some(native_turn) = self.status.active_turn_id.clone()
                {
                    return self
                        .bind_input_to_native_turn(
                            command_id,
                            turn_id,
                            native_turn,
                            context,
                            outcome,
                        )
                        .await;
                }
                self.status.active_command_id = Some(command_id.clone());
                self.status.active_turn_id = Some(turn_id.clone());
                self.active_input = Some(turn_id.clone());
                self.latest_context_message = None;
                self.first_call_usage = FirstCallUsage::default();
                self.native_failure = None;
                self.native_provider_restriction = None;
                self.native_rate_limit_event = None;
                self.final_text = None;
                self.publish_now();
                let session_id = self.status.session_id.as_deref().unwrap_or_default();
                let native_id = format!("claude:{session_id}:{turn_id}:turn.started");
                let context_outcomes = next_input_outcomes(&context, &command_id);
                let mut data = json!({
                    "command_id": command_id,
                    "turn_id": turn_id,
                });
                if !context_outcomes.is_empty() {
                    data["context_outcomes"] = json!(context_outcomes);
                }
                if let Err(error) = self.commit_event("turn.started", native_id, data).await {
                    self.settle_turn_started_persistence(outcome, &error);
                    return Err(error);
                }
                settle(outcome, TurnOutcome::Associated(turn_id));
                // Buffered assistant text drains in the caller's trailing
                // flush, not here, keeping the commit path non-recursive.
                Ok(())
            }
            crate::native::types::CommandLifecycleState::Cancelled => {
                self.cancelled_hook_requests.clear();
                settle(
                    outcome,
                    TurnOutcome::Rejected("Claude did not admit the input".to_owned()),
                );
                Ok(())
            }
            crate::native::types::CommandLifecycleState::Completed
            | crate::native::types::CommandLifecycleState::Other => {
                self.cancelled_hook_requests.clear();
                settle(
                    outcome,
                    TurnOutcome::Unknown(
                        "Claude lifecycle carried an unknown turn state".to_owned(),
                    ),
                );
                self.record_gap("Claude lifecycle carried an unknown turn state")
                    .await
            }
        }
    }

    /// Claude queued this input into its running self-started turn, so the
    /// send joins that turn. The turn stays open until a result names the
    /// input; its command then carries the terminal and final text.
    async fn bind_input_to_native_turn(
        &mut self,
        command_id: String,
        input_id: String,
        turn_id: String,
        context: Vec<ContextItem>,
        outcome: Option<oneshot::Sender<TurnOutcome>>,
    ) -> Result<()> {
        self.status.active_command_id = Some(command_id.clone());
        self.status.native_unbound = false;
        self.status.wake_cancel_pending = false;
        self.active_input = Some(input_id.clone());
        self.publish_now();
        let session_id = self.status.session_id.as_deref().unwrap_or_default();
        let native_id = format!("claude:{session_id}:{input_id}:turn.input_bound");
        let context_outcomes = next_input_outcomes(&context, &command_id);
        let mut data = json!({
            "command_id": command_id,
            "turn_id": turn_id,
            "input_id": input_id,
        });
        if !context_outcomes.is_empty() {
            data["context_outcomes"] = json!(context_outcomes);
        }
        if let Err(error) = self.commit_event("turn.input_bound", native_id, data).await {
            self.settle_turn_started_persistence(outcome, &error);
            return Err(error);
        }
        if let Some(sender) = outcome {
            let _ = sender.send(TurnOutcome::Associated(turn_id));
        }
        Ok(())
    }

    /// Settle a post-dispatch `turn.started` persistence failure. The input
    /// was already written to the CLI, so even a definite batch rejection
    /// proves only that the batch was never committed (a gap covers it),
    /// never a definite native outcome. The command stays `Unknown` with its
    /// exact binding, and fresh input is fenced via `source_unknown`/`failure`
    /// until reconciliation. Only `session.ready` before any input may settle
    /// definite `failed`; the commit latch itself stays clear (no
    /// `writes_blocked`/`batch_unknown`) because the batch is known
    /// uncommitted.
    fn settle_turn_started_persistence(
        &mut self,
        outcome: Option<oneshot::Sender<TurnOutcome>>,
        error: &Error,
    ) {
        let reason = (*error.message).clone();
        self.status.source_unknown = true;
        if self.status.failure.is_none() {
            self.status.failure = Some(reason.clone());
        }
        if let Some(sender) = outcome {
            let _ = sender.send(TurnOutcome::Unknown(reason));
        }
    }

    pub(super) fn settle_pending(&mut self, pending: PendingTurn, outcome: TurnOutcome) {
        if let Some(sender) = pending.outcome {
            let _ = sender.send(outcome);
        }
    }

    /// A queued turn the CLI cancels reaches its terminal state instead of
    /// staying active forever. The cancellation is the terminal fact; it
    /// folds through the same commit path as a result record.
    async fn complete_cancelled_turn(&mut self) -> Result<()> {
        let session_id = self.status.session_id.clone().unwrap_or_default();
        self.complete_turn(&json!({
            "type": "result",
            "terminal_reason": "cancelled",
            "session_id": session_id,
            "user_message_uuid": self.active_input,
        }))
        .await
    }
}

/// Attribute the built-in wrapper only; no vendor path, message, or type
/// reaches the snapshot or event data. Only the owned path was resolved on
/// launch, so unrelated plugin paths never trigger filesystem access.
fn observe_skill_plugin(record: &Value, owned_dirs: &[PathBuf; 2]) -> SkillPluginLoad {
    let owns_path = |candidate: Option<&str>| {
        candidate.is_some_and(|path| {
            Path::new(path).is_absolute()
                && !path.chars().any(char::is_control)
                && owned_dirs.iter().filter_map(|dir| dir.to_str()).any(|dir| {
                    eliot_core::workspace_path_key(path) == eliot_core::workspace_path_key(dir)
                })
        })
    };
    let entries = |key: &str| record[key].as_array().into_iter().flatten();
    let valid_error = |entry: &Value| {
        entry["plugin"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
            && entry["type"]
                .as_str()
                .is_some_and(|value| !value.is_empty())
            && entry["message"].is_string()
    };
    if entries("plugin_errors").any(|entry| valid_error(entry) && owns_path(entry["path"].as_str()))
    {
        return SkillPluginLoad::Failed;
    }
    if entries("plugins").any(|entry| {
        entry["name"].as_str() == Some(eliot_plugin::skill::SKILL_NAME)
            && owns_path(entry["path"].as_str())
    }) {
        return SkillPluginLoad::Loaded;
    }
    // Some older reports put an exact directory in plugin rather than path.
    // A bare name, even the expected one, cannot identify the launch source.
    if entries("plugin_errors").any(|entry| {
        valid_error(entry) && entry.get("path").is_none() && owns_path(entry["plugin"].as_str())
    }) {
        return SkillPluginLoad::Failed;
    }
    SkillPluginLoad::Unverified
}

fn is_manual_compact_boundary(record: &Value) -> bool {
    is_main_thread(record)
        && ["compact_metadata", "compactMetadata"]
            .into_iter()
            .all(|key| {
                record.get(key).is_none_or(|metadata| {
                    metadata.as_object().is_some_and(|metadata| {
                        metadata
                            .get("trigger")
                            .is_none_or(|trigger| trigger == "manual")
                    })
                })
            })
}

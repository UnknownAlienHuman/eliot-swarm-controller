use super::{EventProcessor, NativeReplyState, TurnFacts, TurnOutcome, is_main_thread};
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::native_stdio::StreamState;
use eliot_plugin::session::StreamSource;
use serde_json::Value;

impl EventProcessor {
    pub(super) fn buffer_record(&mut self, record: Value) {
        self.buffer.push(record, &mut self.pending_fault_gap);
    }

    pub(super) async fn flush_buffer(&mut self) -> Result<()> {
        while let Some(front) = self.buffer.front() {
            if self.should_buffer(front) {
                break;
            }
            let record = self.buffer.pop_front().expect("buffer head was checked");
            if let Err(error) = self.process_record(record).await {
                if self.task.is_some() {
                    return self.record_gap(&error.message).await;
                }
                return Err(self
                    .stream_source()
                    .buffered_failure(
                        error,
                        "Buffered Claude native record could not be normalized",
                    )
                    .await);
            }
            if self.writes_blocked {
                break;
            }
        }
        Ok(())
    }

    /// Assistant text may arrive before its lifecycle association; hold it
    /// until the exact turn binds. A permission ask may likewise arrive while
    /// its association is still in flight; hold it for the same reason. A
    /// permission with no association in flight is processed inline (and gaps
    /// outside the exact active turn). Everything else is processed inline.
    fn should_buffer(&self, record: &Value) -> bool {
        let kind = record.get("type").and_then(Value::as_str);
        if kind == Some("assistant") || kind == Some("user") {
            if !is_main_thread(record) {
                return false;
            }
            return !self.status.ready
                || (self.status.active_turn_id.is_none() && self.pending_turn.is_some());
        }
        if kind == Some("control_request") {
            let subtype = record
                .get("request")
                .and_then(|request| request.get("subtype"))
                .and_then(Value::as_str);
            if matches!(subtype, Some("can_use_tool" | "hook_callback")) {
                return self.status.active_turn_id.is_none() && self.pending_turn.is_some();
            }
        }
        false
    }

    pub(super) async fn handle_record(&mut self, record: Value) {
        if self.should_buffer(&record) {
            self.buffer_record(record);
            return;
        }
        if let Err(error) = self.process_record(record).await {
            // The host settles a definite write rejection. Only unresolved
            // observations latch the local source unknown.
            if error.failure_where.as_deref() != Some("plugin.events.put") {
                self.status.source_unknown = true;
                if self.status.failure.is_none() {
                    self.status.failure = Some(*error.message);
                }
            }
            return;
        }
        // An association may have unblocked buffered assistant text.
        let _ = self.flush_buffer().await;
    }

    pub(super) fn preview_record(&mut self, record: &Value, gap: bool) {
        if self.task.is_some() {
            return;
        }
        let Some(session) = self.status.session_id.as_deref() else {
            return;
        };
        if record["session_id"].as_str() != Some(session)
            || !is_main_thread(record)
            || self.status.active_turn_id.is_none()
            || record["turn_id"]
                .as_str()
                .is_some_and(|id| self.status.active_turn_id.as_deref() != Some(id))
        {
            return;
        }
        let Some(turn) = self.status.active_turn_id.as_deref() else {
            return;
        };
        if gap {
            if let Some((bound_turn, message)) = &self.preview_message
                && bound_turn == turn
            {
                self.preview.gap(turn, message);
            }
            self.preview_message = None;
        }
        let event = &record["event"];
        match event["type"].as_str() {
            Some("message_start") => {
                self.preview_message = event["message"]["id"]
                    .as_str()
                    .filter(|_| event["message"]["role"] == "assistant")
                    .map(|id| (turn.to_owned(), id.to_owned()));
            }
            Some("message_stop") => self.preview_message = None,
            Some("content_block_delta") if event["delta"]["type"] == "text_delta" => {
                if let (Some((bound_turn, message)), Some(text)) =
                    (&self.preview_message, event["delta"]["text"].as_str())
                    && bound_turn == turn
                {
                    self.preview.offer(turn, message, text);
                }
            }
            _ => {}
        }
    }

    async fn process_record(&mut self, record: Value) -> Result<()> {
        let kind = record
            .get("type")
            .and_then(Value::as_str)
            .filter(|kind| !kind.trim().is_empty())
            .ok_or_else(|| {
                Error::new(ErrorCode::NativeProtocol, "Claude record omitted its type")
            })?;
        // Sidechains can outlive the parent's turn. Filter before session,
        // association and tool-table checks, never against a later active turn.
        if matches!(kind, "assistant" | "user") && !is_main_thread(&record) {
            return Ok(());
        }
        if kind != "result"
            && let (Some(session_id), Some(turn_id)) = (
                self.status.session_id.as_deref(),
                self.status.active_turn_id.as_deref(),
            )
            && record.get("session_id").and_then(Value::as_str) == Some(session_id)
            && record
                .get("turn_id")
                .and_then(Value::as_str)
                .is_none_or(|observed| observed == turn_id)
        {
            let scope = self
                .status
                .task_input
                .as_ref()
                .map(|input| serde_json::json!(input.scope));
            self.progress
                .pulse(Some(self.host.clone()), turn_id, &self.credential, scope);
        }
        match kind {
            "system" => self.observe_system(&record).await,
            "command_lifecycle" => self.observe_lifecycle(&record).await,
            "assistant" => self.observe_assistant(&record).await,
            "result" => self.complete_turn(&record).await,
            "user" => self.observe_user(&record).await,
            "control_request" => self.observe_control_request(&record).await,
            "control_cancel_request" => {
                self.cancel_hook_callback(&record);
                Ok(())
            }
            "rate_limit_event" => self.observe_rate_limit_event(&record).await,
            _ => {
                if record
                    .get("session_id")
                    .is_some_and(|id| id.as_str() != self.status.session_id.as_deref())
                {
                    return Ok(());
                }
                if kind == "tool_progress" {
                    return Ok(());
                }
                self.record_unclassified("claude.record.type", kind).await
            }
        }
    }

    pub(super) fn check_session(&self, session_id: &str) -> Result<()> {
        if session_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeProtocol,
                "Claude record carried an empty session id",
            ));
        }
        if self.status.session_id.as_deref() != Some(session_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Claude record did not belong to the owned native session",
            ));
        }
        Ok(())
    }

    pub(super) async fn report_pending_fault_gap(&mut self) {
        if !self.gap_reported
            && !self.writes_blocked
            && let Some(reason) = self.pending_fault_gap.take()
        {
            let _ = self.record_gap(&reason).await;
        }
    }

    pub(super) async fn note_frames_drained(&mut self) {
        self.stop_drain.mark_drained();
        self.cancel_all_hook_callbacks();
        if self.stop_drain.is_planned() || self.closed {
            // A sticky record-local fault survives planned stop: flush its
            // gap before end-stop settlement instead of erasing it.
            self.report_pending_fault_gap().await;
            self.finish_pending_end_stop().await;
            return;
        }
        if self.status.stopped {
            return;
        }
        // The reader ended the stream outside a planned stop: the buffered
        // tail is processed first, then the loss is an explicit gap.
        if let Err(error) = self.flush_buffer().await
            && self.status.failure.is_none()
        {
            self.status.failure = Some(*error.message);
        }
        if !self.gap_reported && !self.writes_blocked {
            let reason = self
                .pending_fault_gap
                .take()
                .unwrap_or_else(|| "Claude event stream closed outside a planned stop".to_owned());
            if let Some(pending) = self.pending_turn.take() {
                self.settle_pending(pending, TurnOutcome::Unknown(reason.clone()));
            }
            let _ = self.record_gap(&reason).await;
        } else if let Some(pending) = self.pending_turn.take() {
            self.settle_pending(
                pending,
                TurnOutcome::Unknown(self.status.failure.clone().unwrap_or_else(|| {
                    "Claude event source acknowledgement is unresolved".to_owned()
                })),
            );
        }
        // The CLI died with these asks open: latch every still-available
        // one unknown so later replies never attempt native I/O. The
        // retained asks still close with the turn or stop.
        let lost: Vec<String> = self
            .pending_requests
            .iter()
            .filter(|(_, entry)| entry.reply_state == NativeReplyState::Available)
            .map(|(id, _)| id.clone())
            .collect();
        for request_id in lost {
            if let Some(entry) = self.pending_requests.get_mut(&request_id) {
                entry.reply_state = NativeReplyState::Unknown;
            }
            self.retain_uncertain_id(&request_id).await;
        }
    }

    pub(super) async fn note_stream_state(&mut self, state: StreamState) {
        let reason = match state {
            StreamState::Overflow => "Claude native event queue overflowed".to_owned(),
            StreamState::Malformed(fault) => format!(
                "Claude stream contained an invalid frame ({})",
                fault.describe()
            ),
            // The close is settled in `note_frames_drained`.
            StreamState::Open | StreamState::Closed => return,
        };
        self.pending_fault_gap.get_or_insert(reason);
        self.report_pending_fault_gap().await;
    }

    pub(super) async fn finish_stop(&mut self) -> Result<()> {
        let stopped = self.status.stopped;
        if !self.stream_source().needs_stop_settlement(stopped)? {
            return Ok(());
        }
        // The stopped session consumes no more asks: close every retained one
        // before `session.ended`.
        self.close_pending_requests(None).await?;
        let session = self.status.session_id.clone();
        if let Some(task) = &self.task {
            task.publisher.require_settled("Claude").await?;
        } else {
            self.stream_source()
                .commit_session_end(session.as_deref())
                .await?;
        }
        if let Some(turn_id) = self.status.active_turn_id.clone() {
            self.status.last_turn = Some(TurnFacts {
                command_id: self.status.active_command_id.clone(),
                turn_id,
                status: None,
                native_status: None,
                final_text: None,
                terminal: false,
                write_pending: false,
            });
        }
        if let Some(pending) = self.pending_turn.take() {
            self.settle_pending(
                pending,
                TurnOutcome::Unknown(
                    "Claude stopped before the input association was observed".to_owned(),
                ),
            );
        }
        self.status.stopped = true;
        self.status.ready = false;
        self.status.active_command_id = None;
        self.status.active_turn_id = None;
        self.status.native_unbound = false;
        self.status.wake_cancel_pending = false;
        self.active_input = None;
        self.native_prefix_ended = false;
        self.prefix_usage = None;
        self.interrupted_turn = None;
        Ok(())
    }

    pub(super) async fn finish_pending_end_stop(&mut self) {
        if let Some(receipt) = self.stop_drain.take_ready() {
            receipt.finish(self.finish_stop().await);
        }
    }

    pub(super) async fn commit_request_event(
        &mut self,
        native_id: String,
        data: Value,
    ) -> Result<Option<eliot_core::PermissionRefusal>> {
        self.stream_source()
            .commit_request_event(native_id, data)
            .await
    }

    pub(super) async fn commit_event(
        &mut self,
        kind: &str,
        native_id: String,
        data: Value,
    ) -> Result<()> {
        if let Some(task) = &self.task {
            if self.writes_blocked {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Claude Task source coverage is unresolved",
                ));
            }
            return task
                .retain(kind, native_id, data, self.status.task_input.as_ref())
                .await;
        }
        self.stream_source()
            .commit_event(kind, native_id, data)
            .await?;
        Ok(())
    }

    pub(super) async fn record_unclassified(
        &mut self,
        site: &'static str,
        native_tag: &str,
    ) -> Result<()> {
        // An observed session-start record is only a candidate until Ready
        // compares it with the exact id minted for this native session.
        if !self.status.ready {
            return Ok(());
        }
        let sequence = self.unclassified_sequence;
        self.unclassified_sequence = sequence.checked_add(1).ok_or_else(|| {
            Error::new(
                ErrorCode::Internal,
                "Claude unclassified observation id exhausted",
            )
        })?;
        let native_id = format!("claude:g{}:native_unclassified:{sequence}", self.generation);
        self.commit_event(
            eliot_plugin::native_data::UNCLASSIFIED_NATIVE_EVENT,
            native_id,
            eliot_plugin::native_data::unclassified(site, native_tag),
        )
        .await
    }

    pub(super) async fn record_gap(&mut self, reason: &str) -> Result<()> {
        if let Some(task) = &self.task {
            self.status.source_unknown = true;
            self.status.failure = Some(reason.into());
            self.writes_blocked = true;
            if !self.gap_reported
                && let Some(turn) = &self.status.active_turn_id
            {
                self.gap_reported = true;
                task.retain(
                    "turn.unknown",
                    format!("claude:{turn}:turn.unknown"),
                    serde_json::json!({"turn_id":turn,"reason":reason}),
                    self.status.task_input.as_ref(),
                )
                .await?;
            }
            return Err(Error::new(ErrorCode::SourceIntegrity, reason));
        }
        self.stream_source().record_gap(reason).await
    }

    pub(super) async fn record_coverage_gap(
        &mut self,
        reason: &str,
        families: &[&str],
    ) -> Result<()> {
        if self.task.is_some() {
            return self.record_gap(reason).await;
        }
        self.stream_source()
            .record_coverage_gap(reason, families)
            .await
    }

    /// The shared stream-commit half of this processor.
    pub(super) fn stream_source(&mut self) -> StreamSource<'_> {
        StreamSource {
            sink: &mut self.sink,
            host: &self.host,
            credential: &self.credential,
            agent_id: &self.agent_id,
            generation: self.generation,
            harness: "Claude",
            id_prefix: "claude",
            families: &["session", "turn", "message", "request", "tool"],
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.status.source_unknown,
            batch_unknown: &mut self.status.batch_unknown,
            failure: &mut self.status.failure,
        }
    }
}

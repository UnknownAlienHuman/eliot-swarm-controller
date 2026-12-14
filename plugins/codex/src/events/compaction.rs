use super::*;

impl EventProcessor {
    pub(super) fn begin_compaction(
        &mut self,
        command_id: String,
        baseline_turn_id: Option<String>,
    ) -> Result<()> {
        if !self.status.ready
            || self.status.thread_id.is_none()
            || self.status.active_turn_id.is_some()
            || command_id.trim().is_empty()
            || self.writes_blocked
            || self.status.source_unknown
            || self.status.pending_late_item_readbacks != 0
            || self
                .status
                .compaction
                .as_ref()
                .is_some_and(|progress| progress.terminal_status.is_none())
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex compact requires a ready idle thread and resolved event source",
            ));
        }
        self.status.compaction = Some(CompactionProgress {
            command_id,
            baseline_turn_id,
            ..CompactionProgress::default()
        });
        Ok(())
    }

    pub(super) async fn accept_compaction(&mut self, command_id: &str) -> Result<()> {
        let progress = self
            .status
            .compaction
            .as_mut()
            .filter(|progress| progress.command_id == command_id)
            .ok_or_else(|| {
                Error::new(ErrorCode::BadState, "Codex compact reservation is missing")
            })?;
        if progress.accepted {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex compact was already accepted",
            ));
        }
        progress.accepted = true;
        self.flush_buffer().await
    }

    pub(super) async fn clear_compaction(&mut self, command_id: &str) -> Result<()> {
        let Some(progress) = self.status.compaction.as_ref() else {
            return Ok(());
        };
        if progress.command_id != command_id {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex compact reservation changed",
            ));
        }
        if progress.turn_id.is_some() || progress.terminal_status.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex compact already has native lifecycle evidence",
            ));
        }
        self.status.compaction = None;
        self.flush_buffer().await
    }

    pub(super) fn compaction_notification_matches(&self, method: &str, params: &Value) -> bool {
        if method == "thread/tokenUsage/updated" {
            return false;
        }
        let Some(progress) = self
            .status
            .compaction
            .as_ref()
            .filter(|progress| progress.accepted)
        else {
            return false;
        };
        if params.get("threadId").and_then(Value::as_str) != self.status.thread_id.as_deref() {
            return false;
        }
        if method == "turn/started" {
            let Some(turn_id) = params.pointer("/turn/id").and_then(Value::as_str) else {
                return false;
            };
            return progress.baseline_turn_id.as_deref() != Some(turn_id)
                && progress
                    .turn_id
                    .as_deref()
                    .is_none_or(|known| known == turn_id);
        }
        let turn_id = params
            .get("turnId")
            .and_then(Value::as_str)
            .or_else(|| params.pointer("/turn/id").and_then(Value::as_str));
        progress
            .turn_id
            .as_deref()
            .is_some_and(|known| Some(known) == turn_id)
    }

    pub(super) async fn process_compaction_notification(
        &mut self,
        method: &str,
        params: &Value,
    ) -> Result<bool> {
        if !self.compaction_notification_matches(method, params) {
            return Ok(false);
        }
        match method {
            "turn/started" => {
                let notification: NativeTurnStartedNotification =
                    serde_json::from_value(params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex compact turn/started did not match the installed schema",
                        )
                    })?;
                if matches!(&notification.turn.status, NativeTurnStatus::Other)
                    && let Some(native_tag) = params.pointer("/turn/status").and_then(Value::as_str)
                {
                    self.record_unclassified_native("codex.native_rpc.turn_status", native_tag)
                        .await?;
                }
                if !matches!(
                    notification.turn.status,
                    NativeTurnStatus::InProgress | NativeTurnStatus::Other
                ) {
                    let progress = self.status.compaction.as_mut().unwrap();
                    progress.turn_id = Some(notification.turn.id);
                    progress.terminal_status = Some("unknown".to_owned());
                    return Ok(true);
                }
                self.status.compaction.as_mut().unwrap().turn_id = Some(notification.turn.id);
            }
            "item/started" => {
                let notification: NativeItemStarted = serde_json::from_value(params.clone())
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex compact item/started did not match the installed schema",
                        )
                    })?;
                if self
                    .observe_sub_agent_activity(
                        method,
                        &notification.thread_id,
                        &notification.item,
                        Some(&notification.turn_id),
                    )
                    .await?
                {
                    return Ok(true);
                }
                if let Some((site, native_tag, _)) = unclassified_native_item(&notification.item) {
                    self.record_unclassified_native(site, native_tag).await?;
                }
                if notification.item.get("type").and_then(Value::as_str)
                    == Some("contextCompaction")
                {
                    let item_id = notification
                        .item
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.trim().is_empty())
                        .ok_or_else(|| {
                            Error::new(
                                ErrorCode::NativeProtocol,
                                "Codex contextCompaction start omitted its item id",
                            )
                        })?;
                    let progress = self.status.compaction.as_mut().unwrap();
                    if progress.item_started || progress.item_completed {
                        progress.terminal_status = Some("unknown".to_owned());
                    } else {
                        progress.item_id = Some(item_id.to_owned());
                        progress.item_started = true;
                    }
                }
            }
            "item/completed" => {
                let notification: NativeItemCompletedNotification =
                    serde_json::from_value(params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex compact item/completed did not match the installed schema",
                        )
                    })?;
                if let Some(raw_item) = params.get("item") {
                    if self
                        .observe_sub_agent_activity(
                            method,
                            &notification.thread_id,
                            raw_item,
                            Some(&notification.turn_id),
                        )
                        .await?
                    {
                        return Ok(true);
                    }
                    if let Some((site, native_tag, _)) = unclassified_native_item(raw_item) {
                        self.record_unclassified_native(site, native_tag).await?;
                    }
                }
                if let NativeThreadItem::ContextCompaction(item) = &notification.item {
                    let confirmed = {
                        let progress = self.status.compaction.as_mut().unwrap();
                        if !progress.item_started
                            || progress.item_id.as_deref() != Some(item.id.as_str())
                        {
                            progress.terminal_status = Some("unknown".to_owned());
                            false
                        } else {
                            progress.item_completed = true;
                            true
                        }
                    };
                    if confirmed {
                        self.commit_context_compacted(
                            &notification.thread_id,
                            &notification.turn_id,
                            &item.id,
                        )
                        .await?;
                    }
                }
            }
            "turn/completed" => {
                let notification: NativeTurnCompletedNotification =
                    serde_json::from_value(params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex compact turn/completed did not match the installed schema",
                        )
                    })?;
                if matches!(&notification.turn.status, NativeTurnStatus::Other)
                    && let Some(native_tag) = params.pointer("/turn/status").and_then(Value::as_str)
                {
                    self.record_unclassified_native("codex.native_rpc.turn_status", native_tag)
                        .await?;
                }
                let status = match &notification.turn.status {
                    NativeTurnStatus::Completed => "completed",
                    NativeTurnStatus::Failed => "failed",
                    NativeTurnStatus::Interrupted => "interrupted",
                    NativeTurnStatus::InProgress => "unknown",
                    NativeTurnStatus::Other => "unknown",
                };
                if let Some(error) = notification.turn.error.as_ref() {
                    self.note_compaction_error(
                        &notification.thread_id,
                        &notification.turn.id,
                        &error.message,
                        status == "failed",
                    );
                }
                let progress = self.status.compaction.as_mut().unwrap();
                progress.terminal_status =
                    Some(
                        if status == "completed"
                            && (!progress.item_started || !progress.item_completed)
                        {
                            "lifecycle_missing"
                        } else {
                            status
                        }
                        .to_owned(),
                    );
            }
            "error" => {
                if let Ok(notification) =
                    serde_json::from_value::<NativeErrorNotification>(params.clone())
                    && notification.will_retry == Some(false)
                    && let (Some(thread), Some(turn), Some(error)) = (
                        notification.thread_id,
                        notification.turn_id,
                        notification.error,
                    )
                {
                    self.note_compaction_error(&thread, &turn, &error.message, true);
                }
            }
            _ => {}
        }
        Ok(true)
    }

    fn note_compaction_error(
        &mut self,
        thread_id: &str,
        turn_id: &str,
        message: &str,
        detect_broken_history: bool,
    ) {
        let Some(progress) = self.status.compaction.as_mut().filter(|progress| {
            progress.accepted
                && self.status.thread_id.as_deref() == Some(thread_id)
                && !turn_id.trim().is_empty()
                && progress.turn_id.as_deref() == Some(turn_id)
        }) else {
            return;
        };
        let history_missing_tool_output =
            detect_broken_history && crate::native::types::history_missing_tool_output(message);
        let secrets = SecretPolicy::new(self.secrets.iter().cloned());
        let message = secrets.redact_bounded(message.trim(), 768);
        if !message.is_empty() {
            progress.native_error = Some((turn_id.to_owned(), message));
            progress.history_missing_tool_output |= history_missing_tool_output;
        }
    }
}

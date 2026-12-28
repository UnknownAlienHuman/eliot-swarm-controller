use super::*;

const MAX_MESSAGES_AWAITING_MODEL: usize = 128;

const MUSE_NATIVE_TURN_TRIGGER: &str = "muse.turn/started";

/// Identity of one applied view fact: the cursor names a view revision, so
/// the method plus the item (id, revision) or turn identity distinguishes
/// facts that share it. A replayed copy of the same fact yields the same key.
fn applied_fact_key(method: &str, cursor: &str, params: &Value) -> String {
    let item = params.get("item");
    let field = |value: Option<&Value>| match value {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Number(number)) => number.to_string(),
        _ => String::new(),
    };
    let item_id = field(item.and_then(|item| item.get("itemId")));
    let revision = field(item.and_then(|item| item.get("revision")));
    let turn_id = field(
        params
            .get("turnId")
            .or_else(|| item.and_then(|item| item.get("turnId"))),
    );
    format!("{method}\u{1f}{cursor}\u{1f}{item_id}\u{1f}{revision}\u{1f}{turn_id}")
}

impl EventProcessor {
    pub(super) async fn process_notification(
        &mut self,
        method: String,
        params: Value,
    ) -> Result<()> {
        let cursor = self
            .status
            .session_id
            .as_deref()
            .is_some_and(|session_id| {
                params.get("sessionId").and_then(Value::as_str) == Some(session_id)
            })
            .then(|| params.get("viewCursor").and_then(Value::as_str))
            .flatten()
            .filter(|cursor| !cursor.trim().is_empty())
            .map(str::to_owned);
        // `viewCursor` is a view-revision cursor, not a per-notification id:
        // one revision can carry several facts (the final `item/completed`
        // and `turn/completed` of a turn share it). Deduplicate the exact
        // fact (method, cursor, item/turn identity), never the cursor alone.
        let applied_key = cursor
            .as_deref()
            .map(|cursor| applied_fact_key(&method, cursor, &params));
        if let Some(key) = applied_key.as_deref()
            && self.applied_view_cursors.contains(key)
        {
            // Already-applied replayed copy (live facts queued past
            // `after` alongside their `(after, head]` replay): skip
            // normalization instead of committing the same native id a
            // second time. The first application did the exact
            // session/turn binding and conflict checks.
            return Ok(());
        }
        if method != "turn/completed"
            && let (Some(session_id), Some(turn_id)) = (
                self.status.session_id.as_deref(),
                self.status.active_turn_id.as_deref(),
            )
            && params.get("sessionId").and_then(Value::as_str) == Some(session_id)
            && native_notification_turn_id(&params) == Some(turn_id)
        {
            self.progress.pulse(
                Some(self.host.clone()),
                turn_id,
                &self.credential,
                self.status
                    .task_input_scope
                    .as_ref()
                    .map(|scope| json!(scope)),
            );
        }
        self.apply_notification(method, params).await?;
        if let Some(key) = applied_key {
            self.applied_view_cursors.insert(key);
        }
        Ok(())
    }

    async fn apply_notification(&mut self, method: String, params: Value) -> Result<()> {
        if native_notification_turn_id(&params)
            .is_some_and(|turn_id| self.uncertain_native_turns.contains(turn_id))
        {
            return Ok(());
        }
        if retained_unknown_exempt(&self.status, &params) {
            // Expected history for the retained unknown turn: name its
            // coverage once without declaring a new uncertain outcome. The
            // turn itself stays unknown for Owner resolution. Never replay
            // it as a native trigger, never associate or commit it, and
            // never fail on it — readiness included.
            if !self.gap_reported {
                self.record_coverage_gap(
                    "Muse frame names the retained unknown turn; it stays unknown for Owner resolution",
                    &["turn", "message", "tool", "request"],
                )
                .await?;
            }
            return Ok(());
        }
        if is_owned_subagent_presentation(&method, &params, self.status.session_id.as_deref()) {
            // Muse emits subagent transcript items in the parent's retained
            // session. Their turnId can name an earlier parent turn when a
            // late child notification arrives; the workflow item owns child
            // lifecycle and attribution, so these presentation frames must
            // not be rebound to the currently active parent turn.
            return Ok(());
        }
        if matches!(
            method.as_str(),
            "item/started" | "item/updated" | "item/completed"
        ) && params.pointer("/item/kind").and_then(Value::as_str) == Some("workflow")
        {
            return self.observe_workflow_item(&method, params).await;
        }
        match method.as_str() {
            "log/record" => self.observe_provider_model(&params).await?,
            "log/gap"
                if params.get("subscriptionId").and_then(Value::as_u64)
                    == self.provider_subscription =>
            {
                let reason = "Muse live provider model observation lost coverage";
                self.status.failure = Some(reason.to_owned());
                if let (Some(session), Some(turn)) = (
                    self.status.session_id.as_deref(),
                    self.status.active_turn_id.as_deref(),
                ) {
                    self.inbox
                        .await_reply(cancel_exact_turn(
                            &self.native,
                            session,
                            turn,
                            cancellation_deadline(),
                        ))
                        .await;
                }
                self.record_gap(reason).await?;
            }
            "session/viewHealthChanged" => {
                let health_tag = params
                    .get("health")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let none_reason_tag = params
                    .get("noneReason")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let notification: NativeSessionViewHealthChangedNotification =
                    serde_json::from_value(params).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Muse view-health notification did not match its schema",
                        )
                    })?;
                if self.status.session_id.as_deref() == Some(notification.session_id.as_str()) {
                    if notification.health == NativeViewHealth::Unavailable {
                        self.view_unavailable(
                            &notification.session_id,
                            notification
                                .none_reason
                                .unwrap_or(NativeHistoryNoneReason::Other),
                        )
                        .await?;
                    }
                    if notification.health == NativeViewHealth::Other
                        && let Some(native_tag) = health_tag.as_deref()
                    {
                        self.record_unclassified_native(
                            "muse.session.viewHealthChanged.health",
                            native_tag,
                        )
                        .await?;
                    }
                    if notification.none_reason == Some(NativeHistoryNoneReason::Other)
                        && let Some(native_tag) = none_reason_tag.as_deref()
                    {
                        self.record_unclassified_native(
                            "muse.session.viewHealthChanged.noneReason",
                            native_tag,
                        )
                        .await?;
                    }
                }
            }
            "turn/started" => {
                let notification: NativeTurnStartedNotification = serde_json::from_value(params)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Muse turn/started did not match the 1.4 schema",
                        )
                    })?;
                validate_session_and_turn(
                    &self.status,
                    &notification.session_id,
                    &notification.turn_id,
                )?;
                if self
                    .uncertain_native_starts
                    .contains(&notification.command_id)
                {
                    self.uncertain_native_turns
                        .insert(notification.turn_id.clone());
                    return self
                        .record_gap("Muse turn/start matched a command with an unknown outcome")
                        .await;
                }
                match self.status.active_turn_id.as_deref() {
                    Some(active_turn)
                        if active_turn == notification.turn_id
                            && self
                                .active_native_command_id
                                .as_deref()
                                .is_none_or(|command| command == notification.command_id) =>
                    {
                        self.active_native_command_id = Some(notification.command_id);
                        return Ok(());
                    }
                    Some(_) => {
                        return self
                            .record_gap("Muse turn/started did not match the exact active turn")
                            .await;
                    }
                    None => {
                        self.start_native_turn(
                            notification.session_id,
                            notification.turn_id,
                            Some(notification.command_id),
                            MUSE_NATIVE_TURN_TRIGGER,
                        )
                        .await?
                    }
                }
            }
            "turn/unqueued" => {
                let notification: NativeTurnUnqueuedNotification = serde_json::from_value(params)
                    .map_err(|_| {
                    Error::new(
                        ErrorCode::NativeProtocol,
                        "Muse turn/unqueued did not match the 1.4 schema",
                    )
                })?;
                if self.status.session_id.as_deref() != Some(notification.session_id.as_str()) {
                    return Ok(());
                }
                if !self.status.send_queued
                    || !self.pending_send.as_ref().is_some_and(|send| {
                        send.binding.native_command_id == notification.command_id
                            && send.binding.turn_id.as_ref() == Some(&notification.turn_id)
                    })
                {
                    return Ok(());
                }
                let send = self
                    .pending_send
                    .take()
                    .expect("exact queued input checked");
                self.status.send_queued = false;
                self.status.input = None;
                // The pre-minted turn never runs and no turn/started or
                // turn/completed will follow for it: settle the stranded
                // send through the daemon instead of leaving it
                // dispatched forever.
                let session_id = self.status.session_id.as_deref().unwrap_or_default();
                let native_id = event_id(
                    session_id,
                    &notification.turn_id,
                    &notification.turn_id,
                    "turn.unqueued",
                )?;
                self.commit_event(
                    "turn.unqueued",
                    native_id,
                    json!({"command_id": send.binding.command_id, "turn_id": notification.turn_id}),
                )
                .await?;
            }
            "turn/modelAttemptStarted" => {
                let notification: NativeTurnModelAttemptStartedNotification =
                    serde_json::from_value(params).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Muse model attempt had no exact turn binding",
                        )
                    })?;
                if self.status.session_id.as_deref() != Some(notification.session_id.as_str()) {
                    return Ok(());
                }
                validate_session_and_turn(
                    &self.status,
                    &notification.session_id,
                    &notification.turn_id,
                )?;
                if self.status.active_turn_id.is_none()
                    && !self.pending_native_turn_matches(&notification.turn_id)
                    && !self.uncertain_native_starts.contains(&notification.turn_id)
                    && !self
                        .status
                        .last_turn
                        .as_ref()
                        .is_some_and(|turn| turn.turn_id == notification.turn_id)
                {
                    self.start_native_turn(
                        notification.session_id,
                        notification.turn_id,
                        None,
                        "muse.turn/modelAttemptStarted",
                    )
                    .await?;
                }
            }
            "turn/modelRetryScheduled" => {
                let notification: NativeTurnModelRetryScheduledNotification =
                    match serde_json::from_value(params) {
                        Ok(notification) => notification,
                        Err(_) => {
                            return self
                                .record_unclassified_native(
                                    "muse.notification",
                                    "turn/modelRetryScheduled",
                                )
                                .await;
                        }
                    };
                if self.status.session_id.as_deref() != Some(notification.session_id.as_str()) {
                    return Ok(());
                }
                if self.status.active_turn_id.as_deref() != Some(notification.turn_id.as_str()) {
                    // A delayed view fact cannot become a notice on a newer
                    // live turn or revive the terminal turn it belonged to.
                    if self
                        .status
                        .last_turn
                        .as_ref()
                        .is_some_and(|turn| turn.turn_id == notification.turn_id && turn.terminal)
                    {
                        return Ok(());
                    }
                    return self
                        .record_unclassified_native("muse.notification", "turn/modelRetryScheduled")
                        .await;
                }
                if notification.view_cursor.trim().is_empty()
                    || notification.attempt == 0
                    || notification.next_attempt <= notification.attempt
                    || notification.next_attempt > notification.max_attempts
                    || notification.source_range.get("stream").is_none()
                    || notification.source_range.get("first").is_none()
                    || notification.source_range.get("first")
                        != notification.source_range.get("last")
                {
                    return self
                        .record_unclassified_native("muse.notification", "turn/modelRetryScheduled")
                        .await;
                }
                let native_id = event_id(
                    &notification.session_id,
                    &notification.turn_id,
                    &eliot_core::task_revision_digest(
                        applied_fact_key(
                            "turn/modelRetryScheduled",
                            &notification.view_cursor,
                            &serde_json::json!({"turnId": notification.turn_id}),
                        )
                        .as_bytes(),
                    ),
                    "turn.notice",
                )?;
                let notice = NativeNotice {
                    turn_id: notification.turn_id,
                    kind: NativeNoticeKind::Retrying,
                    provider_kind: None,
                    message: Some(format!(
                        "Muse model retry {}/{} scheduled after {} ms",
                        notification.next_attempt,
                        notification.max_attempts,
                        notification.retry_delay_ms
                    )),
                    truncated: false,
                };
                notice.validate()?;
                self.commit_event(
                    "turn.notice",
                    native_id,
                    serde_json::to_value(notice).map_err(|_| {
                        Error::new(
                            ErrorCode::Internal,
                            "Muse retry notice could not be encoded",
                        )
                    })?,
                )
                .await?;
            }
            "item/started" => {
                let notification: NativeItemStartedNotification = serde_json::from_value(params)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Muse item/started did not match the 1.4 schema",
                        )
                    })?;
                if notification.item.kind == "compaction" {
                    self.validate_compaction_binding(
                        &notification.session_id,
                        notification.item.turn_id.as_deref(),
                    )?;
                } else if !self
                    .admit_ordinary_item(
                        "muse.item.started.out_of_turn",
                        &notification.session_id,
                        &notification.item,
                    )
                    .await?
                {
                    return Ok(());
                }
                if self.task.is_none() {
                    self.start_tool(&notification.item).await?;
                }
            }
            "item/updated" => {
                // Full re-emission at a higher revision; no per-delta event
                // is folded. The authoritative terminal object from
                // `item/completed` carries every committed tool fact, so an
                // update alone normalizes nothing.
                let notification: NativeItemCompletedNotification = serde_json::from_value(params)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Muse item/updated did not match the 1.4 schema",
                        )
                    })?;
                // A session mismatch still gaps: the frame names another
                // stream. A non-active turn binding (stale replay, batch
                // race on the self-updating host) carries no committable
                // state, so it is ignored instead of gapping the source;
                // the terminal `item/completed` keeps strict validation
                // and still commits every tool fact.
                if self.status.session_id.as_deref() != Some(notification.session_id.as_str()) {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Muse notification did not belong to the owned native session",
                    ));
                }
                if let Some(turn_id) = notification.item.turn_id.as_deref()
                    && !turn_id.trim().is_empty()
                    && self.status.active_turn_id.as_deref() != Some(turn_id)
                {
                    return Ok(());
                }
            }
            "item/completed" => {
                let notification: NativeItemCompletedNotification =
                    serde_json::from_value(params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Muse item/completed did not match the 1.4 schema",
                        )
                    })?;
                if notification.item.kind == "compaction" {
                    self.complete_compaction(&notification.session_id, &notification.item)
                        .await?;
                } else {
                    if !self
                        .admit_ordinary_item(
                            "muse.item.completed.out_of_turn",
                            &notification.session_id,
                            &notification.item,
                        )
                        .await?
                    {
                        return Ok(());
                    }
                    if notification.item.kind == "agentMessage" {
                        let text = notification.item.text.as_deref().ok_or_else(|| {
                            Error::new(
                                ErrorCode::NativeProtocol,
                                "Muse agentMessage omitted its text",
                            )
                        })?;
                        if self.status.model_mismatch.is_none() {
                            let bytes = self.messages.awaiting_bytes.saturating_add(text.len());
                            if bytes > MAX_TEXT_BYTES
                                || self.messages.awaiting_model.len() >= MAX_MESSAGES_AWAITING_MODEL
                            {
                                return self
                                    .record_gap(
                                        "Muse messages awaiting provider evidence exceeded their bound",
                                    )
                                    .await;
                            }
                            self.messages.awaiting_bytes = bytes;
                            self.messages
                                .awaiting_model
                                .push((notification.item.item_id, text.to_owned()));
                        }
                    } else if self.task.is_none() {
                        self.complete_tool(&notification.item).await?;
                    }
                }
            }
            "item/delta" => {
                // Streaming deltas for delta-streamed kinds (installed
                // 1.4.25 stable surface, SS4.4.1): deltas never bump the
                // item revision, and the authoritative terminal
                // `item/completed` carries every committed tool fact, so a
                // delta folds no bus fact and is explicitly ignored.
            }
            "turn/completed" => {
                self.complete_turn(params).await?;
            }
            "turn/toolBatchSubmitted" => {
                // Batch-submission scheduling signal (installed 1.4.25
                // experimental surface): the submitted calls arrive as
                // `item/started`, so the batch notice itself carries no
                // committable lifecycle fact and is explicitly ignored.
            }
            "usage/changed" => {
                // Optional quota sample: a malformed sample is dropped
                // without invalidating unrelated lifecycle evidence. Valid
                // over-quota measurements (usedPercent > 100) are retained.
                let usage: crate::native::types::NativeSubscriptionUsage =
                    match serde_json::from_value(params) {
                        Ok(usage) => usage,
                        Err(_) => return Ok(()),
                    };
                if usage.observed_at_ms < 0
                    || usage.window.window_duration_mins <= 0
                    || usage.window.resets_at_ms < 0
                    || usage.weekly.resets_at_ms < 0
                    || usage.window.used_percent < 0
                    || usage.weekly.used_percent < 0
                {
                    return Ok(());
                }
                let observation = eliot_core::api::harness::QuotaObservation {
                    observed_at_ms: usage.observed_at_ms,
                    windows: vec![
                        eliot_core::api::harness::QuotaWindow {
                            label: "5-hour".to_owned(),
                            used_percent: usage.window.used_percent as f64,
                            resets_at_ms: Some(usage.window.resets_at_ms),
                            window_duration_mins: Some(usage.window.window_duration_mins),
                        },
                        eliot_core::api::harness::QuotaWindow {
                            label: "Weekly".to_owned(),
                            used_percent: usage.weekly.used_percent as f64,
                            resets_at_ms: Some(usage.weekly.resets_at_ms),
                            window_duration_mins: Some(10080),
                        },
                    ],
                };
                if observation.validate().is_err() {
                    return Ok(());
                }
                self.commit_event(
                    "quota.observed",
                    ulid::Ulid::generate().to_string(),
                    json!({"observation":observation}),
                )
                .await?;
            }
            "session/tokenUsage" => {
                self.observe_session_token_usage(params).await?;
            }
            "session/contextUsage" => {
                self.observe_session_context_usage(params).await?;
            }
            "approval/resolved" => {
                self.resolve_approval(params).await?;
            }
            "approval/updated" => {
                self.refresh_approval(params).await?;
            }
            "userInput/settled" => {
                self.settle_user_input(params).await?;
            }
            "session/started" => {
                self.observe_session_started(&params).await?;
            }
            "session/todoListChanged" => {
                // Full todo-list snapshot (SessionTodoListChangedParams).
                // This processor tracks no todo state; ignored deliberately
                // instead of recorded as unclassified noise.
            }
            "session/branchChanged" => {
                // Durable workspace-branch observation
                // (SessionBranchChangedParams). Branch tracking lives with
                // Git custody outside this processor; ignored deliberately
                // instead of recorded as unclassified noise.
            }
            "turn/foregroundCompleted" => {
                // Foreground work done while background reminder checks hold
                // the turn open (TurnForegroundCompletedParams). Explicitly
                // non-terminal: the turn ends only at turn/completed, which
                // this processor already tracks. Ignored deliberately
                // instead of recorded as unclassified noise.
            }
            "session/closed" => {
                let notification: NativeSessionClosedNotification = serde_json::from_value(params)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Muse session/closed did not match the 1.4 schema",
                        )
                    })?;
                if self.status.session_id.as_deref() == Some(notification.session_id.as_str())
                    && !self.stop_drain.is_planned()
                {
                    return self
                        .record_gap("Muse session closed outside a planned stop")
                        .await;
                }
            }
            "session/statusChanged" => {
                // Load-state broadcast (SessionStatusChangedParams): the same
                // (status, attention) facts live on the Session object and the
                // turn lifecycle, which this processor already tracks. Ignored
                // deliberately instead of recorded as unclassified noise.
            }
            "view/gap" => {
                let notification: crate::native::types::NativeViewGapNotification =
                    serde_json::from_value(params).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Muse view/gap did not match the 1.4 schema",
                        )
                    })?;
                if self.status.session_id.as_deref() == Some(notification.session_id.as_str()) {
                    if self.task.is_some() {
                        return self
                            .record_gap("Muse Task view stream reported a delivery gap")
                            .await;
                    }
                    return self
                        .stream_source()
                        .record_gap_range_until(
                            "Muse view stream reported a delivery gap",
                            Some(notification.after),
                            Some(notification.next),
                            Instant::now() + EVENT_DEADLINE,
                        )
                        .await;
                }
            }
            _ => {
                let belongs_to_owned_session = params
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .is_none_or(|session_id| self.status.session_id.as_deref() == Some(session_id));
                if belongs_to_owned_session {
                    self.record_unclassified_native("muse.notification", &method)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn observe_session_started(&mut self, params: &Value) -> Result<()> {
        let notification: NativeSessionStartedNotification = serde_json::from_value(params.clone())
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Muse session/started omitted its exact session id",
                )
            })?;
        if notification.session.session_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeProtocol,
                "Muse session/started omitted its exact session id",
            ));
        }
        if self
            .status
            .session_id
            .as_deref()
            .is_some_and(|existing| existing != notification.session.session_id)
        {
            return self
                .record_gap("Muse session host announced a second session in one Agent generation")
                .await;
        }
        self.status.session_id = Some(notification.session.session_id);
        Ok(())
    }
}

/// Return true only for a well-formed subagent transcript item from this
/// exact owned session. Workflow items carry the authoritative child
/// lifecycle; this secondary presentation view is safe to ignore even when
/// its parent turn has already ended.
fn is_owned_subagent_presentation(
    method: &str,
    params: &Value,
    owned_session_id: Option<&str>,
) -> bool {
    if !matches!(method, "item/started" | "item/updated" | "item/completed")
        || params.pointer("/item/kind").and_then(Value::as_str) != Some("subagent")
    {
        return false;
    }
    let Some(owned_session_id) = owned_session_id else {
        return false;
    };
    let Ok(NativeItemStartedNotification {
        session_id, item, ..
    }) = serde_json::from_value(params.clone())
    else {
        return false;
    };
    session_id == owned_session_id
        && !item.item_id.trim().is_empty()
        && item.revision > 0
        && !item.status.trim().is_empty()
        && item
            .turn_id
            .as_deref()
            .is_some_and(|turn_id| !turn_id.trim().is_empty())
        && params
            .pointer("/item/subagentId")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
        && params
            .pointer("/item/workflowRunId")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
}

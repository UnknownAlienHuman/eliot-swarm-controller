use super::*;

const MAX_CHANGED_PATHS: usize = 1_000;

#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
struct CodexGitBranchSwitch {
    branch: String,
    cwd: String,
    native_at_ms: i64,
    turn_id: String,
    item_id: String,
}

impl EventProcessor {
    async fn note_native_error(&mut self, params: Value) -> Result<()> {
        let Ok(notification) = serde_json::from_value::<NativeErrorNotification>(params) else {
            return Ok(());
        };
        let (Some(thread_id), Some(turn_id), Some(error)) = (
            notification.thread_id.as_deref(),
            notification.turn_id.as_deref(),
            notification.error.as_ref(),
        ) else {
            return Ok(());
        };
        if self.status.active_turn_id.as_deref() != Some(turn_id)
            || self.status.active_command_id.is_none()
        {
            return Ok(());
        }
        validate_thread_and_turn(&self.status, thread_id, turn_id)?;
        // Codex emits structured 429/403 notices as reconnect attempts.
        // An explicit refusal is known even when the transport retries it.
        self.turn_has_work_or_uncertain_effects |= error.provider_restriction().is_none();

        self.notice_seq = self.notice_seq.checked_add(1).ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "Codex notice sequence overflow")
        })?;
        let kind = native_error_notice_kind(error, notification.will_retry == Some(true));
        let secrets = SecretPolicy::new(self.secrets.iter().cloned());
        let data = native_notice_data(turn_id, kind, error, &secrets)?;
        let native_id = event_id(
            thread_id,
            turn_id,
            &format!("error-{}", self.notice_seq),
            "turn.notice",
        )?;
        self.commit_event("turn.notice", native_id, data).await
    }

    pub(super) async fn record_unclassified_native(
        &mut self,
        site: &'static str,
        native_tag: &str,
    ) -> Result<()> {
        let thread_id = self
            .status
            .thread_id
            .as_deref()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex unclassified notification has no owned native thread",
                )
            })?
            .to_owned();
        if !self
            .unclassified_deduper
            .should_emit(&thread_id, site, native_tag)
        {
            return Ok(());
        }
        self.notice_seq = self.notice_seq.wrapping_add(1);
        let item_id = format!("unclassified-{}", self.notice_seq);
        let native_id = event_id(&thread_id, "session", &item_id, UNCLASSIFIED_NATIVE_EVENT)?;
        self.commit_event(
            UNCLASSIFIED_NATIVE_EVENT,
            native_id,
            unclassified(site, native_tag),
        )
        .await?;
        self.unclassified_deduper
            .note_emitted(&thread_id, site, native_tag);
        Ok(())
    }

    pub(super) fn is_last_terminal_turn(&self, turn_id: &str) -> bool {
        self.status.last_turn.as_ref().is_some_and(|last| {
            last.turn_id == turn_id
                && last.terminal
                && matches!(
                    last.status.as_deref(),
                    Some("completed" | "interrupted" | "failed")
                )
        })
    }

    async fn qualify_out_of_turn_item(
        &mut self,
        site: &'static str,
        thread_id: &str,
        turn_id: &str,
        item: &Value,
        gap_reason: &'static str,
    ) -> Result<()> {
        let malformed = || {
            Error::new(
                ErrorCode::NativeProtocol,
                "Codex out-of-turn item omitted its native type or item id",
            )
        };
        let item_type = item["type"]
            .as_str()
            .filter(|item_type| !item_type.trim().is_empty())
            .ok_or_else(malformed)?;
        if item["id"].as_str().is_none_or(|id| id.trim().is_empty()) {
            return Err(malformed());
        }
        if self.is_last_terminal_turn(turn_id) {
            return self.record_unclassified_native(site, item_type).await;
        }
        if self.child_readbacks.len() >= children::MAX_CHILD_THREADS {
            return self.record_gap(gap_reason).await;
        }
        // The old transport proves queued frames during preparation. Once
        // stdin is being closed, the verified replacement can read the same
        // retained thread while the actor consumes the old stdout tail.
        let client = self.restart_readback().unwrap_or(&self.native).clone();
        let thread_id = thread_id.to_owned();
        let turn_id = turn_id.to_owned();
        let native_tag = if eliot_core::is_native_discriminator(item_type) {
            item_type.to_owned()
        } else {
            String::new()
        };
        self.status.pending_late_item_readbacks += 1;
        self.child_readbacks.spawn(async move {
            let terminal = crate::host::find_owned_turn(
                &client,
                &thread_id,
                &turn_id,
                Instant::now() + EVENT_DEADLINE,
            )
            .await
            .ok()
            .flatten()
            .is_some_and(|turn| {
                matches!(
                    turn["status"].as_str(),
                    Some("completed" | "interrupted" | "failed")
                )
            });
            ChildReadback::OwnedLateItem {
                thread_id,
                site,
                native_tag,
                terminal,
                gap_reason,
            }
        });
        Ok(())
    }

    async fn observe_account_quota(&mut self, params: &Value) -> Result<()> {
        if !self.publish_account_quota || !self.status.ready {
            return Ok(());
        }
        let Some(now) = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        else {
            return Ok(());
        };
        let Some(observation) = crate::discovery::quota_observation(params, now) else {
            return Ok(());
        };
        // Refresh an unchanged observation before its ordinary TTL expires.
        let refresh_ms = eliot_core::api::HARNESS_READ_TTL_MS as i64 / 2;
        if self.last_quota.as_ref().is_some_and(|previous| {
            previous.windows == observation.windows
                && now >= previous.observed_at_ms
                && now - previous.observed_at_ms < refresh_ms
        }) {
            return Ok(());
        }
        self.commit_event(
            "quota.observed",
            ulid::Ulid::generate().to_string(),
            json!({"observation": observation}),
        )
        .await?;
        self.last_quota = Some(observation);
        Ok(())
    }

    pub(super) async fn process_notification(&mut self, method: &str, params: Value) -> Result<()> {
        if self.is_repeated_terminal(method, &params) {
            return Ok(());
        }
        if self
            .process_compaction_notification(method, &params)
            .await?
        {
            return Ok(());
        }
        if turn_activity_notification(method)
            && let Some(turn) = self.status.active_turn_id.as_deref()
            && params.get("turnId").and_then(Value::as_str) == Some(turn)
        {
            self.turn_has_work_or_uncertain_effects = true;
        }
        let native_turn_status = raw_turn_status(&params).map(str::to_owned);
        match method {
            "turn/started" => {
                let notification: NativeTurnStartedNotification = serde_json::from_value(params)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex turn/started notification was malformed",
                        )
                    })?;
                validate_thread_and_turn(
                    &self.status,
                    &notification.thread_id,
                    &notification.turn.id,
                )?;
                if self.status.active_turn_id.as_deref() != Some(notification.turn.id.as_str()) {
                    return self
                        .record_gap("Codex turn/started did not match the exact submitted turn")
                        .await;
                }
                if matches!(&notification.turn.status, NativeTurnStatus::Other)
                    && let Some(native_tag) = native_turn_status.as_deref()
                {
                    self.record_unclassified_native("codex.native_rpc.turn_status", native_tag)
                        .await?;
                }
                self.turn_has_work_or_uncertain_effects |=
                    has_non_user_items(&notification.turn.items);
            }
            "item/started" => {
                let notification: NativeItemStarted =
                    serde_json::from_value(params).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex item/started did not match the native schema",
                        )
                    })?;
                validate_thread_and_turn(
                    &self.status,
                    &notification.thread_id,
                    &notification.turn_id,
                )?;
                if self.status.active_turn_id.as_deref() != Some(notification.turn_id.as_str()) {
                    // The start DTO carries a raw item for the ordinary
                    // projection. Validate known item shapes before treating
                    // an out-of-turn start as diagnostic evidence.
                    serde_json::from_value::<NativeThreadItem>(notification.item.clone()).map_err(
                        |_| {
                            Error::new(
                                ErrorCode::NativeProtocol,
                                "Codex out-of-turn item/started did not match the native schema",
                            )
                        },
                    )?;
                    return self
                        .qualify_out_of_turn_item(
                            "codex.native_rpc.item_started.out_of_turn",
                            &notification.thread_id,
                            &notification.turn_id,
                            &notification.item,
                            "Codex item/started was outside the exact active turn",
                        )
                        .await;
                }
                let item_type = notification
                    .item
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                self.turn_has_work_or_uncertain_effects |= item_type != "userMessage";
                if self
                    .observe_sub_agent_activity(
                        method,
                        &notification.thread_id,
                        &notification.item,
                        Some(&notification.turn_id),
                    )
                    .await?
                {
                    return Ok(());
                }
                if let Some((site, native_tag, _)) = unclassified_native_item(&notification.item) {
                    self.record_unclassified_native(site, native_tag).await?;
                }
                self.observe_spawn(&notification.item, false, &notification.turn_id)
                    .await?;
                if is_tool_type(item_type) {
                    let Some((item_id, item_type, _)) = tool_item(&notification.item) else {
                        return self
                            .record_gap("Codex tool start omitted its exact item id")
                            .await;
                    };
                    let command_id = self.status.active_command_id.clone().ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "Codex tool start has no exact Eliot command",
                        )
                    })?;
                    let native_id = event_id(
                        self.status.thread_id.as_deref().unwrap_or_default(),
                        &notification.turn_id,
                        &item_id,
                        "tool.started",
                    )?;
                    let mut data = json!({
                        "command_id": command_id,
                        "turn_id": notification.turn_id,
                        "item_id": item_id,
                        "tool": item_type,
                    });
                    if let Some(at) = notification.started_at_ms {
                        data["native_at_ms"] = json!(at);
                    }
                    if let Some(command) = command_text(&notification.item) {
                        data["command"] = Value::String(
                            SecretPolicy::new(self.secrets.iter().cloned())
                                .redact_bounded(&command, MAX_TOOL_COMMAND_BYTES),
                        );
                    }
                    if item_type == "commandExecution"
                        && let Ok(command) = serde_json::from_value::<NativeCommandExecutionItem>(
                            notification.item.clone(),
                        )
                    {
                        data["cwd"] = Value::String(command.cwd);
                    }
                    self.commit_event("tool.started", native_id, data).await?;
                    self.open_tools.insert(item_id, item_type);
                }
            }
            "item/completed" => {
                let notification: NativeItemCompletedNotification =
                    serde_json::from_value(params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex item/completed did not match the native schema",
                        )
                    })?;
                validate_thread_and_turn(
                    &self.status,
                    &notification.thread_id,
                    &notification.turn_id,
                )?;
                if self.status.active_turn_id.as_deref() != Some(notification.turn_id.as_str()) {
                    return self
                        .qualify_out_of_turn_item(
                            "codex.native_rpc.item_completed.out_of_turn",
                            &notification.thread_id,
                            &notification.turn_id,
                            &params["item"],
                            "Codex item/completed was outside the exact active turn",
                        )
                        .await;
                }
                let raw_item = params.get("item").cloned().unwrap_or(Value::Null);
                let item_type = raw_item
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                self.turn_has_work_or_uncertain_effects |= item_type != "userMessage";
                if self
                    .observe_sub_agent_activity(
                        method,
                        &notification.thread_id,
                        &raw_item,
                        Some(&notification.turn_id),
                    )
                    .await?
                {
                    return Ok(());
                }
                if let Some((site, native_tag, suppress_tool_terminal)) =
                    unclassified_native_item(&raw_item)
                {
                    self.record_unclassified_native(site, native_tag).await?;
                    if suppress_tool_terminal {
                        return Ok(());
                    }
                }
                self.observe_spawn(&raw_item, true, &notification.turn_id)
                    .await?;
                if let NativeThreadItem::ContextCompaction(item) = &notification.item {
                    self.commit_context_compacted(
                        &notification.thread_id,
                        &notification.turn_id,
                        &item.id,
                    )
                    .await?;
                } else if item_type == "agentMessage" {
                    self.complete_message(&notification.turn_id, &raw_item)
                        .await?;
                } else if is_tool_type(item_type) {
                    self.complete_tool(
                        &notification.turn_id,
                        &raw_item,
                        notification.completed_at_ms,
                    )
                    .await?;
                }
            }
            "turn/completed" => {
                self.complete_turn(params).await?;
            }
            "thread/tokenUsage/updated" => {
                self.note_token_usage(&params).await?;
            }
            "account/rateLimits/updated" => self.observe_account_quota(&params).await?,
            "serverRequest/resolved" => {
                self.resolve_server_request(params).await?;
            }
            "thread/started" => {
                self.observe_thread_started(&params).await?;
            }
            "error" => {
                self.note_native_error(params).await?;
            }
            "warning" | "mcpServer/startupStatus/updated" => {
                let policy = SecretPolicy::new(self.secrets.iter().cloned());
                let bound = self.status.thread_id.as_deref();
                let observed = if method == "warning" {
                    self.warnings.observe(bound, params, &policy)?
                } else {
                    self.warnings
                        .observe_startup_status(bound, params, &policy)?
                };
                if let Some(batch) = observed {
                    self.stream_source()
                        .commit_singleton_batch(
                            NATIVE_WARNING_EVENT,
                            batch.id,
                            batch.data,
                            &batch.nonce,
                        )
                        .await?;
                }
                self.status.unbound_warnings_dropped = self.warnings.unbound_dropped();
                self.status.malformed_warnings_dropped = self.warnings.malformed_dropped();
            }
            // Codex provides no versioned action contract for this opaque
            // metadata. Its contents are never read or retained.
            "turn/moderationMetadata" => {}
            _ if is_advisory_notification(method) => {}
            _ => {
                if self.status.ready
                    && params
                        .get("threadId")
                        .is_none_or(|id| id.as_str() == self.status.thread_id.as_deref())
                {
                    self.record_unclassified_native("codex.native_rpc.notification", method)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn complete_message(&mut self, turn_id: &str, item: &Value) -> Result<()> {
        let item_id = item
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex agentMessage omitted its item id",
                )
            })?;
        let text = item.get("text").and_then(Value::as_str).ok_or_else(|| {
            Error::new(
                ErrorCode::NativeProtocol,
                "Codex agentMessage omitted its text",
            )
        })?;
        let text = SecretPolicy::new(self.secrets.iter().cloned()).redact_text(text);
        let mut data = json!({
            "command_id": self.status.active_command_id.as_deref().unwrap_or_default(),
            "turn_id": turn_id,
            "text": text,
        });
        if eliot_core::api::valid_preview_id(item_id) {
            data["message_id"] = Value::String(item_id.to_owned());
        }
        let phase = native_message_phase(item);
        if let Some(phase) = phase {
            data["phase"] = Value::String(phase.to_owned());
        }
        let native_id = event_id(
            self.status.thread_id.as_deref().unwrap_or_default(),
            turn_id,
            item_id,
            "message.completed",
        )?;
        let is_final = matches!(phase, Some("final_answer") | None);
        let commit = self.stream_source().commit_message(native_id, data).await?;
        // A blank reply is no message, so it never overwrites the terminal text.
        if matches!(commit, MessageCommit::Committed | MessageCommit::Retained) && is_final {
            self.final_text = Some(text);
        }
        Ok(())
    }

    async fn complete_tool(
        &mut self,
        turn_id: &str,
        item: &Value,
        completed_at_ms: i64,
    ) -> Result<()> {
        let Some((item_id, item_type, native_status)) = tool_item(item) else {
            return self
                .record_gap("Codex tool completion omitted its exact item id")
                .await;
        };
        let command_id = self.status.active_command_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Codex tool completion has no Eliot command",
            )
        })?;
        let native_id = event_id(
            self.status.thread_id.as_deref().unwrap_or_default(),
            turn_id,
            &item_id,
            "tool.completed",
        )?;
        let completed_file_change =
            item_type == "fileChange" && native_status.as_deref() == Some("completed");
        let mut data = json!({
            "command_id": command_id,
            "turn_id": turn_id,
            "item_id": item_id,
            "tool": item_type,
            "native_at_ms": completed_at_ms,
        });
        if let Some(ref native_status) = native_status {
            data["status"] = Value::String(native_status.clone());
        }
        if item_type == "commandExecution" {
            // A native shape change must not fail the event: the completion is
            // committed with its status alone, exactly as before this mapping.
            if let Ok(command) = serde_json::from_value::<NativeCommandExecutionItem>(item.clone())
            {
                if let Some(exit_code) = command.exit_code {
                    data["exit_code"] = json!(exit_code);
                }
                if native_status.as_deref() == Some("completed")
                    && command.exit_code == Some(0)
                    && let Some(branch) = simple_git_switch_branch(item)
                    && !command.cwd.trim().is_empty()
                {
                    data["git_branch_switch"] = json!(CodexGitBranchSwitch {
                        branch,
                        cwd: command.cwd,
                        native_at_ms: completed_at_ms,
                        turn_id: turn_id.to_owned(),
                        item_id: item_id.clone(),
                    });
                }
                // A failure without its reason is a bare `failed`; keep the tail
                // that usually says why. Success keeps its exit code only.
                if native_status.as_deref() == Some("failed")
                    && let Some(output) = command.aggregated_output.as_deref()
                {
                    let tail = failed_output_tail(output, &self.secrets);
                    if let Some(tail) = tail {
                        data["error_tail"] = Value::String(tail);
                    }
                }
            }
        }
        if completed_file_change {
            // Installed ThreadItem/FileUpdateChange: only native path fields,
            // including update.move_path, are edit hints; diffs are never persisted.
            let file_change: NativeFileChangeItem =
                serde_json::from_value(item.clone()).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeProtocol,
                        "Codex completed fileChange did not match the native schema",
                    )
                })?;
            data["changed_paths"] = json!([]);
            data["changed_paths_truncated"] = Value::Bool(false);
            // Reserve the complete envelope and escaped path bytes. `true` is
            // shorter than `false`, so marking truncation cannot exceed this budget.
            let mut metadata_bytes = serde_json::to_vec(&data)
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Codex fileChange metadata could not be encoded",
                    )
                })?
                .len();
            let mut changed_paths = Vec::new();
            let mut truncated = false;
            'paths: for change in file_change.changes {
                let move_path = match change.kind {
                    NativePatchChangeKind::Update { move_path } => move_path,
                    NativePatchChangeKind::Add | NativePatchChangeKind::Delete => None,
                    NativePatchChangeKind::Other => {
                        truncated = true;
                        continue;
                    }
                };
                for path in std::iter::once(change.path).chain(move_path) {
                    let path_bytes = serde_json::to_vec(&path)
                        .map_err(|_| {
                            Error::new(
                                ErrorCode::Internal,
                                "Codex fileChange path could not be encoded",
                            )
                        })?
                        .len()
                        + usize::from(!changed_paths.is_empty());
                    if path.is_empty()
                        || changed_paths.len() >= MAX_CHANGED_PATHS
                        || metadata_bytes.saturating_add(path_bytes) > MAX_EVENT_BYTES
                    {
                        truncated = true;
                        break 'paths;
                    }
                    metadata_bytes += path_bytes;
                    changed_paths.push(path);
                }
            }
            data["changed_paths"] = json!(changed_paths);
            data["changed_paths_truncated"] = Value::Bool(truncated);
        }
        self.commit_event("tool.completed", native_id, data).await?;
        self.open_tools.remove(&item_id);
        Ok(())
    }

    pub(super) async fn observe_thread_started(&mut self, params: &Value) -> Result<()> {
        let thread_id = params
            .get("thread")
            .and_then(|thread| thread.get("id"))
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex thread/started omitted its exact thread id",
                )
            })?;
        if let Some(owned) = self.status.thread_id.clone()
            && owned != thread_id
        {
            let thread = params.get("thread");
            // Two independent confirmations, both verified against the
            // installed 0.167.1 v2 schema: the legacy
            // `source.subAgent.thread_spawn.parent_thread_id` and the new
            // top-level `thread.parentThreadId` (set only for subagents).
            // Either names a known parent (the owned thread or a
            // confirmed child for nesting).
            let legacy_parent = thread.and_then(spawned_parent_thread);
            let top_parent = thread.and_then(top_level_parent_thread);
            let parent = legacy_parent
                .filter(|parent| self.children.is_parent(&owned, parent))
                .or_else(|| top_parent.filter(|parent| self.children.is_parent(&owned, parent)));
            if let Some(parent) = parent {
                let parent = parent.to_owned();
                if let Err(reason) = self.children.confirm(&owned, thread_id) {
                    return self.record_gap(reason).await;
                }
                let spawn_item = thread
                    .and_then(spawned_item_id)
                    .or_else(|| self.children.sole_pending_item(&parent))
                    .map(str::to_owned);
                if let Some(turn) = spawn_item
                    .as_deref()
                    .and_then(|item| self.children.pending_spawn_turn(&parent, item))
                {
                    self.children
                        .spawn_turns
                        .entry(thread_id.to_owned())
                        .or_insert(turn);
                }
                self.children.parents.insert(thread_id.to_owned(), parent);
                if let Some(spawn_item) = spawn_item {
                    self.children
                        .spawn_items
                        .insert(thread_id.to_owned(), spawn_item);
                }
                return self.ensure_child_registered(thread_id).await;
            }
            return self
                .record_gap("Codex app-server announced a second thread in one Agent generation")
                .await;
        }
        self.status.thread_id = Some(thread_id.to_owned());
        Ok(())
    }
}

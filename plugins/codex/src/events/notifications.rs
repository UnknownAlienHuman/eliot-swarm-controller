use super::*;

const MAX_CHANGED_PATHS: usize = 1_000;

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
        if self.is_child(&params) {
            return self.child_event(method, &params).await;
        }
        if turn_activity_notification(method)
            && let Some(turn) = self.status.active_turn_id.as_deref()
            && params.get("turnId").and_then(Value::as_str) == Some(turn)
        {
            self.turn_has_work_or_uncertain_effects = true;
        }

        match method {
            "turn/started" => {}
            "hook/completed" => {
                let run = &params["run"];
                if let Some(pending) = &mut self.pending_reads
                    && params["turnId"].as_str() == self.status.active_turn_id.as_deref()
                    && let Some(id) = run["id"]
                        .as_str()
                        .and_then(|s| s.strip_prefix("post-tool-use:"))
                    && let Some((_, item)) = id.split_once("config.toml:")
                    && let Some(whole) = run["entries"].as_array().and_then(|entries| {
                        entries
                            .iter()
                            .find_map(|entry| match entry["text"].as_str()? {
                                "swarm-read:whole" => Some(true),
                                "swarm-read:cut" => Some(false),
                                _ => None,
                            })
                    })
                    && let Some((native_id, data)) = pending.remove(item)
                {
                    self.finish_read(native_id, data, whole).await?;
                }
            }
            "item/started" | "item/completed" => {
                self.item(&params, method == "item/completed").await?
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
            "warning" | "mcpServer/startupStatus/updated" => self.warning(method, &params).await?,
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

    async fn item(&mut self, p: &Value, completed: bool) -> Result<()> {
        let (Some(thread), Some(turn)) = (p["threadId"].as_str(), p["turnId"].as_str()) else {
            return Ok(());
        };
        let item = &p["item"];
        let tag = item["type"].as_str().unwrap_or_default();
        if self.status.active_turn_id.as_deref() != Some(turn) {
            return self
                .record_unclassified_native("codex.native_rpc.item.out_of_turn", tag)
                .await;
        }
        self.turn_has_work_or_uncertain_effects |= tag != "userMessage";
        self.spawn_item(thread, item).await?;
        if let Some((site, native_tag, suppress)) = unclassified_native_item(item) {
            self.record_unclassified_native(site, native_tag).await?;
            if completed && suppress {
                return Ok(());
            }
        }
        let Some(id) = item["id"].as_str() else {
            return Ok(());
        };
        let policy = SecretPolicy::new(self.secrets.iter());
        let mut data = json!({"command_id":self.status.active_command_id,"turn_id":turn});
        if tag == "contextCompaction" && completed {
            return self.commit_context_compacted(thread, turn, id).await;
        }
        if tag == "agentMessage" && completed {
            let Some(text) = item["text"].as_str() else {
                return Ok(());
            };
            let text = policy.redact_text(text);
            data["text"] = json!(text);
            if eliot_core::api::valid_preview_id(id) {
                data["message_id"] = json!(id);
            }
            let phase = native_message_phase(item);
            if let Some(phase) = phase {
                data["phase"] = json!(phase);
            }
            let key = event_id(thread, turn, id, "message.completed")?;
            let commit = self.stream_source().commit_message(key, data).await?;
            if matches!(commit, MessageCommit::Committed | MessageCommit::Retained)
                && matches!(phase, Some("final_answer") | None)
            {
                self.final_text = Some(text);
            }
            return Ok(());
        }
        if !is_tool_type(tag) {
            return Ok(());
        }
        let kind = if completed {
            "tool.completed"
        } else {
            "tool.started"
        };
        data["item_id"] = json!(id);
        data["tool"] = json!(tag);
        let at = &p[if completed {
            "completedAtMs"
        } else {
            "startedAtMs"
        }];
        if at.is_i64() {
            data["native_at_ms"] = at.clone();
        }
        if !completed {
            if let Some(command) = command_text(item) {
                data["command"] = json!(policy.redact_bounded(&command, MAX_TOOL_COMMAND_BYTES));
            }
            if tag == "commandExecution" {
                data["cwd"] = item["cwd"].clone();
            }
            self.open_tools.insert(id.into(), tag.into());
        } else {
            self.open_tools.remove(id);
            if item["status"].is_string() {
                data["status"] = item["status"].clone();
            }
            if tag == "commandExecution" {
                if item["exitCode"].is_i64() {
                    data["exit_code"] = item["exitCode"].clone();
                }
                if item["status"] == "completed" && item["exitCode"] == 0 {
                    let reads = super::native::file_reads(item, &policy);
                    if !reads.is_empty() {
                        data["file_reads"] = Value::Array(reads);
                    }
                }
                if item["status"] == "completed"
                    && item["exitCode"] == 0
                    && let Some(branch) = simple_git_switch_branch(item)
                {
                    data["git_branch_switch"] = json!({"branch":branch,"cwd":item["cwd"],"native_at_ms":at,"turn_id":turn,"item_id":id});
                }
                if item["status"] == "failed"
                    && let Some(tail) = item["aggregatedOutput"]
                        .as_str()
                        .and_then(|text| failed_output_tail(text, &self.secrets))
                {
                    data["error_tail"] = json!(tail);
                }
            }
            if tag == "fileChange" && item["status"] == "completed" {
                let mut paths = Vec::new();
                let mut bytes = data.to_string().len() + 64;
                let mut truncated = false;
                for path in item["changes"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .flat_map(|c| [&c["path"], &c["kind"]["move_path"]])
                    .filter(|v| v.is_string())
                {
                    bytes += path.to_string().len() + 1;
                    if paths.len() >= MAX_CHANGED_PATHS || bytes > MAX_EVENT_BYTES {
                        truncated = true;
                        break;
                    }
                    paths.push(path);
                }
                data["changed_paths"] = json!(paths);
                data["changed_paths_truncated"] = json!(truncated);
            }
        }
        let native_id = event_id(thread, turn, id, kind)?;
        if data["file_reads"].is_array() {
            // The app-server reports the original output before PostToolUse
            // sees the per-call cut. Retain only the candidate metadata.
            if let Some(pending) = &mut self.pending_reads {
                pending.insert(id.to_owned(), (native_id, data));
                return Ok(());
            }
            return self.finish_read(native_id, data, false).await;
        }
        self.commit_event(kind, native_id, data).await
    }

    pub(super) async fn finish_read(
        &mut self,
        native_id: String,
        mut data: Value,
        whole: bool,
    ) -> Result<()> {
        if !whole && let Some(reads) = data["file_reads"].as_array_mut() {
            for read in reads {
                *read = json!({"path":read["path"],"complete":false});
            }
        }
        self.commit_event("tool.completed", native_id, data).await
    }
}

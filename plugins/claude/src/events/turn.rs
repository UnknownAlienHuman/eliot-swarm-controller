use super::*;
use eliot_core::{
    FailureOrigin, ProviderRestriction, ProviderRestrictionKind, SessionCost, SessionTokenTotals,
    SessionUsage, TurnOutcome, usage_counter,
};

impl Events {
    pub(super) fn inventory(&mut self, r: &Value) {
        let owns = |path: &Value| {
            path.as_str()
                .is_some_and(|path| session::paths_equal(&self.skill, std::path::Path::new(path)))
        };
        let rows = |key: &str| r[key].as_array().into_iter().flatten();
        self.skill_load = if rows("plugin_errors").any(|e| owns(&e["path"]) || owns(&e["plugin"])) {
            "failed"
        } else if rows("plugins")
            .any(|e| e["name"] == eliot_plugin::skill::SKILL_NAME && owns(&e["path"]))
        {
            "loaded"
        } else {
            "unverified"
        };
        if let Some(servers) = r["mcp_servers"].as_array() {
            let mut servers = servers
                .iter()
                .map(|s| {
                    Some(json!({
                        "name":self.client.policy.redact_text(s["name"].as_str()?),
                        "status":self.client.policy.redact_text(s["status"].as_str()?)
                    }))
                })
                .collect::<Option<Vec<_>>>();
            if let Some(entries) = &mut servers {
                entries.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
            }
            self.mcp = servers.map(Value::Array);
        }
    }

    pub(super) fn preview(&mut self, event: &Value, gap: bool) {
        let Some(turn) = &mut self.turn else { return };
        if gap && let Some(id) = turn.preview.take() {
            self.preview.gap(&turn.id, &id);
        }
        match event["type"].as_str() {
            Some("message_start") => {
                turn.preview = event["message"]["id"].as_str().map(str::to_owned)
            }
            Some("message_stop") => turn.preview = None,
            Some("content_block_delta")
                if self.task.is_none() && event["delta"]["type"] == "text_delta" =>
            {
                if let (Some(id), Some(text)) = (&turn.preview, event["delta"]["text"].as_str()) {
                    self.preview.offer(&turn.id, id, text);
                }
            }
            // The assistant block may precede the final token count.
            Some("message_delta") => {
                if let Some(count) = context(&event["usage"]) {
                    turn.context = Some(count);
                }
            }
            _ => {}
        }
    }

    pub(super) async fn message(&mut self, r: &Value) -> Result<()> {
        let turn = self.turn.as_mut().unwrap();
        let message = &r["message"];
        let blocks = || message["content"].as_array().into_iter().flatten();
        let policy = &self.client.policy;
        let protocol = crate::settings::load_or_defaults().protocol;
        let mut tools = Vec::new();
        let mut has_tool = false;
        for b in blocks() {
            let mut data = turn.data();
            let (kind, id, name) = match b["type"].as_str() {
                Some("tool_use") => {
                    has_tool = true;
                    let (Some(id), Some(name)) = (b["id"].as_str(), b["name"].as_str()) else {
                        continue;
                    };
                    if self.task.is_some() || turn.tools.contains_key(id) {
                        continue;
                    }
                    let input = &b["input"];
                    let path = ["file_path", "notebook_path", "path"]
                        .iter()
                        .find_map(|key| input[*key].as_str())
                        .and_then(|path| {
                            eliot_plugin::edit_path::evidence(&self.workspace, path, policy)
                        });
                    turn.tools.insert(
                        id.into(),
                        Tool {
                            name: name.into(),
                            path,
                            read_offset: input["offset"].as_u64(),
                            read_limit: input["limit"].as_u64(),
                            cwd: None,
                        },
                    );
                    if input["run_in_background"] == true {
                        data["native_background"] = json!(true);
                        self.background.insert(id.into(), turn.id.clone());
                    }
                    if let Some(command) = input["command"].as_str() {
                        session::attach_tool_command(&mut data, command, policy);
                    }
                    ("tool.started", id, name.to_owned())
                }
                Some("tool_result") => {
                    let Some(id) = b["tool_use_id"].as_str() else {
                        continue;
                    };
                    let Some(tool) = turn.tools.remove(id) else {
                        continue;
                    };
                    if b["is_error"] == true {
                        data["status"] = json!("error");
                        let output = b["content"]
                            .as_str()
                            .or_else(|| b["content"][0]["text"].as_str());
                        session::attach_native_error(&mut data, output, policy);
                    } else {
                        data["status"] = json!("completed");
                        if protocol
                            .file_read_tools
                            .iter()
                            .any(|name| name == &tool.name)
                            && let Some(ContextEditPath::Relative { path }) = &tool.path
                        {
                            let result = &r["tool_use_result"];
                            let file = &result["file"];
                            let output = b["content"]
                                .as_str()
                                .or_else(|| b["content"][0]["text"].as_str());
                            let intact = result["truncated"] != true
                                && file["truncated"] != true
                                && !output.is_some_and(|s| s.contains("<persisted-output>"));
                            let mut read = json!({"path":path, "complete":false,
                                "offset":tool.read_offset, "limit":tool.read_limit});
                            if intact {
                                if let (Some(lines), Some(total)) =
                                    (file["numLines"].as_u64(), file["totalLines"].as_u64())
                                {
                                    let start = file["startLine"]
                                        .as_u64()
                                        .or(tool.read_offset)
                                        .unwrap_or(1)
                                        .saturating_sub(1);
                                    let end = start.saturating_add(lines);
                                    read["complete"] = json!(start == 0 && end == total);
                                    read["line_start"] = json!(start);
                                    read["line_end"] = json!(end);
                                    read["eof"] = json!(end == total);
                                } else {
                                    read["complete"] = json!(
                                        tool.read_offset.is_none()
                                            && tool.read_limit.is_none()
                                            && output.is_some()
                                    );
                                }
                            }
                            data["file_reads"] = json!([read]);
                        }
                        if protocol.write_tools.iter().any(|name| name == &tool.name)
                            && let Some(ContextEditPath::Relative { path }) = tool.path
                            && eliot_core::api::valid_diff_path(&path)
                        {
                            data["changed_paths"] = json!([path]);
                        }
                        if let Some(cwd) = tool.cwd {
                            data["shell_execution_cwd"] = json!(cwd);
                        }
                    }
                    ("tool.completed", id, tool.name)
                }
                _ => continue,
            };
            data["item_id"] = json!(id);
            data["tool"] = json!(name);
            if protocol.shell_tools.iter().any(|known| known == &name) {
                data["tool_kind"] = json!("shell");
            }
            if let Some(at) = eliot_plugin::quota::rfc3339_ms(r.get("timestamp")) {
                data["native_at_ms"] = json!(at);
            }
            tools.push(NativeEvent {
                kind: kind.into(),
                native_id: format!("claude:{}:{}:{kind}:{id}", self.id, turn.id),
                data,
                ts: None,
            });
        }
        if !tools.is_empty() {
            self.source().commit_tool_events(tools).await?;
        }
        if r["type"] != "assistant" {
            return Ok(());
        }
        let turn = self.turn.as_mut().unwrap();
        let text = blocks()
            .filter(|b| b["type"] == "text")
            .filter_map(|b| b["text"].as_str())
            .collect::<String>();
        let text = self.client.policy.redact_text(&text);
        turn.failure = r["error"]
            .as_str()
            .map(|kind| (kind.to_owned(), text.clone()));
        let output = turn.failure.is_none() && message["model"] != "<synthetic>";
        let mut data = turn.data();
        if output {
            let usage = &message["usage"];
            turn.first.observe(true, call_input(usage));
            turn.context = context(usage);
            turn.model = message["model"].as_str().map(str::to_owned);
            if let Some(model) = &turn.model {
                data["model"] = json!(model);
            }
        } else {
            data["model_output"] = json!(false);
        }
        if has_tool {
            turn.text = None;
        }
        let id = r["uuid"].as_str().unwrap_or_default();
        if session::is_blank_native_text(&text) {
            if data["model"].is_string() {
                self.emit("turn.model_observed", id, data).await?;
            }
        } else {
            if let Some(mid) = message["id"]
                .as_str()
                .filter(|id| eliot_core::api::valid_preview_id(id))
            {
                data["message_id"] = json!(mid);
            }
            data["text"] = json!(text);
            if output && !has_tool {
                turn.text = Some(text);
            }
            self.emit("message.completed", id, data).await?;
        }
        Ok(())
    }

    pub(super) async fn complete(&mut self, r: &Value) -> Result<()> {
        self.close_requests().await?;
        let mut turn = self.turn.take().unwrap();
        let reason = r["terminal_reason"].as_str().unwrap_or_default();
        let reported = match reason {
            "" if turn.manual_compact && r["subtype"] == "success" && r["is_error"] == false => {
                TurnOutcome::Success
            }
            _ => crate::capabilities::terminal_outcome(Some(reason)),
        };
        let settings = crate::settings::load_or_defaults();
        let errors = &settings.errors;
        let mut restriction = turn.failure.as_ref().and_then(|(code_kind, _)| {
            classify_failure(errors, code_kind).and_then(|(_, _, restriction)| {
                restriction.map(|restriction_kind| ProviderRestriction {
                    kind: restriction_kind,
                    retry_after: None,
                    code: Some(code_kind.clone()),
                    http_status: None,
                })
            })
        });
        let outcome =
            eliot_plugin::settle::terminal_outcome(reported, restriction.as_ref().map(|r| r.kind));
        let mut data = turn.data();
        let status = reason;
        data["outcome"] = json!(outcome);
        data["status"] = json!(if outcome == TurnOutcome::Failure {
            "failed"
        } else if status.is_empty() {
            "completed"
        } else {
            status
        });
        if !status.is_empty() {
            data["native_status"] = json!(status);
        }
        if outcome == TurnOutcome::Failure {
            if let Some(retry_after) = turn.rate_limit {
                let limit = restriction.get_or_insert(ProviderRestriction {
                    kind: ProviderRestrictionKind::RateLimit,
                    retry_after,
                    code: Some("rate_limit_event".into()),
                    http_status: None,
                });
                if limit.kind == ProviderRestrictionKind::RateLimit {
                    limit.retry_after = retry_after;
                }
            }
            attach_failure(
                &mut data,
                turn.failure.as_ref(),
                errors,
                restriction,
                &self.client.policy,
            );
        }
        let usage = match turn.prefix.take() {
            Some(prefix) => TurnUsage::sum_native(
                "main_loop_turn",
                std::iter::once(prefix).chain(result_usage(r)),
            ),
            None => result_usage(r),
        };
        if let Some(usage) = turn.first.finish("main_loop_turn", usage) {
            data["usage"] = json!(usage);
        }
        if let Some(servers) = &self.mcp {
            data["mcp_servers"] = servers.clone();
            data["mcp_servers_verified"] = json!(true);
        }
        data["eliot_skill_plugin_load"] = json!(self.skill_load);
        if let Some(model) = &turn.model {
            data["effective_model"] = json!(model);
        }
        if turn.empty_hooks > 0 {
            data["empty_after_tool_hooks"] = json!(turn.empty_hooks);
        }
        if let Some(text) = &turn.text {
            session::attach_final_text(&mut data, text);
        }
        let mut last = turn.data();
        last["terminal"] = json!(true);
        last["status"] = json!(outcome.terminal_status());
        if let Some(native) = data.get("native_status") {
            last["native_status"] = native.clone();
        }
        last["final_text"] = data["final_text"].clone();
        self.emit("turn.completed", &turn.id, data).await?;
        self.last = last;
        if let Some(usage) = result_session_usage(r, turn.model.as_deref(), turn.context) {
            self.emit(
                "session.usage",
                &turn.id,
                json!({"usage":usage,"boundary_turn_id":turn.id}),
            )
            .await?;
        }
        Ok(())
    }
}

fn attach_failure(
    data: &mut Value,
    failure: Option<&(String, String)>,
    errors: &crate::settings::Errors,
    restriction: Option<ProviderRestriction>,
    policy: &SecretPolicy,
) {
    use FailureOrigin::*;
    let (kind, message) = failure.map_or(("", ""), |(k, m)| (k.as_str(), m.as_str()));
    let (code, origin) = classify_failure(errors, kind)
        .map(|(code, origin, _)| (code, origin))
        .unwrap_or((
            ErrorCode::Unknown,
            if restriction.is_some() {
                Provider
            } else {
                Unknown
            },
        ));
    if code != ErrorCode::Unknown {
        let message = if message.is_empty() { kind } else { message };
        session::attach_native_error_with_code(data, Some(message), Some(code.as_str()), policy);
    }
    if let Some(r) = restriction {
        session::attach_provider_restriction(data, r, policy);
    }
    let evidence = if kind.is_empty() {
        "Claude terminal result"
    } else {
        "Claude assistant.error"
    };
    session::attach_failure_origin(data, "claude", origin, evidence, policy);
}

fn classify_failure(
    errors: &crate::settings::Errors,
    kind: &str,
) -> Option<(ErrorCode, FailureOrigin, Option<ProviderRestrictionKind>)> {
    use FailureOrigin::*;
    let has = |codes: &[String]| codes.iter().any(|code| code == kind);
    if has(&errors.quota) {
        Some((
            ErrorCode::QuotaExhausted,
            Provider,
            Some(ProviderRestrictionKind::Quota),
        ))
    } else if has(&errors.auth_failed) {
        Some((
            ErrorCode::AuthenticationFailed,
            Provider,
            Some(ProviderRestrictionKind::Auth),
        ))
    } else if has(&errors.oauth_org) {
        Some((
            ErrorCode::OauthOrgNotAllowed,
            Provider,
            Some(ProviderRestrictionKind::Auth),
        ))
    } else if has(&errors.account_hold) {
        Some((
            ErrorCode::AccountOnHold,
            Provider,
            Some(ProviderRestrictionKind::Auth),
        ))
    } else if has(&errors.rate) {
        Some((
            ErrorCode::RateLimit,
            Provider,
            Some(ProviderRestrictionKind::RateLimit),
        ))
    } else if has(&errors.overload) {
        Some((ErrorCode::Overloaded, Provider, None))
    } else if has(&errors.model_missing) {
        Some((ErrorCode::ModelNotFound, Provider, None))
    } else if has(&errors.server) {
        Some((ErrorCode::ServerError, Provider, None))
    } else if has(&errors.cloud_credential) {
        Some((ErrorCode::CloudCredentialError, Environment, None))
    } else if has(&errors.invalid) {
        Some((ErrorCode::InvalidRequest, Harness, None))
    } else if has(&errors.max_output) {
        Some((ErrorCode::MaxOutputTokens, Harness, None))
    } else if has(&errors.api) {
        Some((ErrorCode::ApiError, Unknown, None))
    } else {
        None
    }
}

fn call_input(usage: &Value) -> Option<i64> {
    eliot_plugin::usage::call_input_tokens(
        "claude",
        usage_counter(usage.get("input_tokens")),
        usage_counter(usage.get("cache_read_input_tokens")),
        usage_counter(usage.get("cache_creation_input_tokens")),
    )
}

fn context(usage: &Value) -> Option<i64> {
    call_input(usage)?.checked_add(usage_counter(usage.get("output_tokens"))?)
}

pub(super) fn result_usage(record: &Value) -> Option<TurnUsage> {
    let usage = record.get("usage")?.as_object()?;
    TurnUsage::from_native(
        "main_loop_turn",
        TurnUsage {
            input_tokens: usage_counter(usage.get("input_tokens")),
            output_tokens: usage_counter(usage.get("output_tokens")),
            cache_read_tokens: usage_counter(usage.get("cache_read_input_tokens")),
            cache_write_tokens: usage_counter(usage.get("cache_creation_input_tokens")),
            ..TurnUsage::default()
        },
    )
}

fn result_session_tokens(r: &Value) -> Option<SessionTokenTotals> {
    let models = r["modelUsage"].as_object()?;
    let total = |key: &str| {
        models
            .values()
            .filter_map(|m| usage_counter(m.get(key)))
            .reduce(i64::saturating_add)
    };
    let tokens = SessionTokenTotals {
        input_tokens: total("inputTokens"),
        output_tokens: total("outputTokens"),
        cache_read_tokens: total("cacheReadInputTokens"),
        cache_write_tokens: total("cacheCreationInputTokens"),
    };
    (tokens.input_tokens.is_some()
        || tokens.output_tokens.is_some()
        || tokens.cache_read_tokens.is_some()
        || tokens.cache_write_tokens.is_some())
    .then_some(tokens)
}
fn result_session_usage(
    record: &Value,
    latest_model: Option<&str>,
    used: Option<i64>,
) -> Option<SessionUsage> {
    let cumulative_tokens = result_session_tokens(record);
    let amount = record
        .get("total_cost_usd")
        .and_then(Value::as_f64)
        .filter(|amount| amount.is_finite() && *amount >= 0.0);
    let window = latest_model
        .and_then(|model| record["modelUsage"][model]["contextWindow"].as_i64())
        .filter(|window| *window > 0);
    if cumulative_tokens.is_none() && amount.is_none() && used.is_none() && window.is_none() {
        return None;
    }
    let mut usage = SessionUsage {
        context_used_tokens: used,
        context_window_tokens: window,
        cumulative_tokens,
        cumulative_cost: amount.map(|amount| SessionCost {
            amount: Some(amount),
            unit: Some("usd_estimate".to_owned()),
        }),
        source: Some("claude:result".to_owned()),
        observed_at: None,
    };
    usage.retain_valid_context();
    Some(usage)
}

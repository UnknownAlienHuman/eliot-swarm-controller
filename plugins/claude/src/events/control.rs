use super::*;
use eliot_plugin::{
    AgentCommandParams,
    protocol::HookEvent,
    session::{rejected_control, request_event_id},
};
use tokio::time::Instant;

fn approval_summary(tool: &str, input: &Value) -> String {
    let labels = [
        ("file_path", "File"),
        ("notebook_path", "Notebook"),
        ("path", "Path"),
        ("paths", "Paths"),
        ("command", "Command"),
        ("description", "Description"),
        ("url", "URL"),
        ("query", "Query"),
        ("pattern", "Pattern"),
        ("prompt", "Prompt"),
        ("old_string", "Replace"),
        ("new_string", "With"),
        ("content", "Content"),
        ("cell_id", "Cell"),
        ("new_source", "New source"),
    ];
    let mut lines = vec![format!("{tool} tool permission request")];
    let known = labels
        .iter()
        .filter_map(|&(key, label)| input.get(key).map(|value| (label, value)));
    let other = input
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(key, _)| !labels.iter().any(|(name, _)| name == key))
        .map(|(key, value)| (key.as_str(), value));
    for (label, value) in known.chain(other) {
        match value.as_str() {
            Some(text) if text.contains('\n') => {
                lines.push(format!("{label}:\n{}", text.trim_end()))
            }
            Some(text) => lines.push(format!("{label}: {text}")),
            None => lines.push(format!("{label}: {value}")),
        }
    }
    lines.join("\n")
}

impl Events {
    pub fn model(&self, id: &str) -> Option<&Value> {
        self.models
            .as_array()?
            .iter()
            .filter(|m| m["value"] == id || m["resolvedModel"] == id)
            .max_by_key(|m| m["supportsAutoMode"] == true)
    }

    pub async fn configure(&self, args: &Value) -> Result<Value> {
        if !self.idle() {
            return Ok(rejected_control(
                "Claude must be idle to configure the model",
            ));
        }
        let Some(id) = args["model"].as_str().filter(|id| !id.trim().is_empty()) else {
            return Ok(rejected_control("Claude configure needs a model"));
        };
        let entry = self.model(id);
        if self.auto_mode && entry.is_some_and(|m| m["supportsAutoMode"] != true) {
            return Ok(rejected_control(
                "Claude model does not support auto permission mode",
            ));
        }
        let result = match self
            .client
            .control("set_model", json!({"model":id}), deadline())
            .await
        {
            Ok(_) => json!({"state":"applied","accepted_model":id,"model_verified":false}),
            Err(e) if e.code == ErrorCode::NativeRejected => {
                json!({
                    "state":"rejected", "reason":e.message, "origin":"harness",
                    "origin_evidence":"Claude set_model returned a native error",
                    "where":"plugin.claude.configure.set_model"
                })
            }
            Err(e) if session::native_no_write(e.code.as_str()) => rejected_control(&e.message),
            Err(e) => return Err(e),
        };
        Ok(session::with_model_catalogue_diagnostic(
            result,
            entry.is_none(),
        ))
    }

    pub async fn interrupt(&mut self, id: &str) -> Result<Value> {
        let turn =
            self.turn.as_mut().filter(|t| t.id == id).ok_or_else(|| {
                Error::new(ErrorCode::StaleTurn, "Claude turn is no longer active")
            })?;
        if turn.interrupted {
            return Ok(Value::Null);
        }
        let reply = self
            .client
            .control("interrupt", json!({}), deadline())
            .await?;
        turn.interrupted = true;
        Ok(reply)
    }

    pub(super) async fn control(&mut self, r: &Value) -> Result<()> {
        let id = r["request_id"].as_str().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeProtocol,
                "Claude control has no request_id",
            )
        })?;
        let request = &r["request"];
        match request["subtype"].as_str().unwrap_or_default() {
            "hook_callback" => self.hook(id, request).await,
            "can_use_tool" => self.ask(id, request).await,
            other => {
                let response = json!({
                    "subtype":"error", "request_id":id, "error":"Unsupported Claude control request"
                });
                self.client
                    .write(
                        json!({"type":"control_response","response":response}),
                        deadline(),
                    )
                    .await?;
                self.unknown("claude.control_request.subtype", other).await
            }
        }
    }

    async fn ask(&mut self, id: &str, request: &Value) -> Result<()> {
        let tool = request["tool_name"].as_str().unwrap_or_default();
        let input = &request["input"];
        let Some(turn) = &self.turn else {
            return self.deny(id, "No active Claude turn").await;
        };
        if self.task_attempt {
            let reason = format!(
                "Claude Task lacks permission for {tool}; interactive approval is unavailable"
            );
            let notice = json!({"turn_id":turn.id,"kind":"error","message":reason});
            self.deny(id, &reason).await?;
            return self.emit("turn.notice", id, notice).await;
        }
        let mut data = turn.data();
        let summary = self
            .client
            .policy
            .redact_text(&approval_summary(tool, input));
        data["request_id"] = json!(id);
        data["kind"] = json!("approval");
        data["details"] = json!({"summary":summary,"choices":[
            {"id":"approve","label":"Approve","decision":"approve","feedback_allowed":false},
            {"id":"deny","label":"Deny","decision":"deny","feedback_allowed":false}
        ],"feedback_allowed":false});
        if let Some(command) = session::shell_permission_command(tool, Some(input)) {
            data[eliot_core::COMMAND_GUARD_CONTEXT_FIELD] = json!({"commands":[command]});
        }
        if data.to_string().len() > eliot_plugin::MAX_EVENT_BYTES {
            return self
                .deny(id, "Claude permission input is too large to display")
                .await;
        }
        let native_id = request_event_id(id, "request.opened", "claude", "Claude")?;
        let refusal = self.source().commit_request_event(native_id, data).await?;
        self.turn
            .as_mut()
            .unwrap()
            .requests
            .insert(id.into(), input.clone());
        if let Some(refusal) = refusal {
            self.deny(id, &refusal.message).await?;
            self.close_request(id, None).await?;
        }
        Ok(())
    }

    async fn deny(&self, id: &str, message: &str) -> Result<()> {
        self.client
            .respond(id, json!({"behavior":"deny","message":message}), deadline())
            .await
    }

    pub async fn permission_reply(&mut self, p: &AgentCommandParams) -> Result<Value> {
        let (turn, id) = session::request_reply_ids(p, "Claude")?;
        let Some(input) = self
            .turn
            .as_ref()
            .filter(|t| t.id == turn)
            .and_then(|t| t.requests.get(id))
        else {
            return Ok(rejected_control("Claude request is no longer pending"));
        };
        let args = eliot_core::requests::ApprovalArgs::parse(&p.args)?;
        if args.feedback.is_some()
            || args
                .choice_id
                .as_deref()
                .is_some_and(|choice| choice != p.verb.as_str())
        {
            return Ok(rejected_control("Invalid Claude approval choice"));
        }
        if p.verb == eliot_plugin::AgentCommandVerb::Approve {
            self.client
                .respond(
                    id,
                    json!({"behavior":"allow","updatedInput":input}),
                    deadline(),
                )
                .await?;
        } else {
            self.deny(id, "Eliot denied this tool call.").await?;
        }
        self.close_request(id, Some(&p.command_id)).await?;
        Ok(session::request_reply_applied(&p.command_id, id, turn))
    }

    pub(super) async fn close_request(&mut self, id: &str, command: Option<&str>) -> Result<()> {
        if let Some(turn) = &mut self.turn
            && turn.requests.remove(id).is_some()
        {
            let (kind, data) = session::request_settlement_event(id, &turn.id, command);
            self.commit(kind, request_event_id(id, kind, "claude", "Claude")?, data)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn close_requests(&mut self) -> Result<()> {
        if let Some(turn) = &self.turn {
            for id in turn.requests.keys().cloned().collect::<Vec<_>>() {
                self.close_request(&id, None).await?;
            }
        }
        Ok(())
    }

    async fn hook(&mut self, id: &str, request: &Value) -> Result<()> {
        let input = &request["input"];
        let name = input["hook_event_name"].as_str().unwrap_or_default();
        let tool_id = input["tool_use_id"]
            .as_str()
            .or(request["tool_use_id"].as_str())
            .unwrap_or_default();
        let settings = crate::settings::load_or_defaults();
        let hooks = &settings.hooks;
        let before = name == hooks.pre_tool_use_event.as_str();
        let success = name == hooks.post_tool_use_event.as_str();
        let deadline = Instant::now()
            + std::time::Duration::from_millis(
                request["deadline_ms"]
                    .as_u64()
                    .unwrap_or(hooks.default_timeout_ms)
                    .min(hooks.max_timeout_ms),
            );
        let Some(turn) = self.turn.as_mut().filter(|t| {
            self.task.is_none()
                && main_thread(input)
                && (before || success || name == hooks.post_tool_use_failure_event.as_str())
                && t.tools.contains_key(tool_id)
        }) else {
            return self.client.respond(id, json!({}), deadline).await;
        };
        let tool = turn.tools.get_mut(tool_id).unwrap();
        let protocol = &settings.protocol;
        let operation = if protocol.read_tools.iter().any(|name| name == &tool.name) {
            Some("read")
        } else if protocol.write_tools.iter().any(|name| name == &tool.name) {
            Some("write")
        } else if protocol.shell_tools.iter().any(|name| name == &tool.name) {
            Some("exec")
        } else {
            None
        };
        if success && protocol.shell_tools.iter().any(|name| name == &tool.name) {
            tool.cwd = input["cwd"]
                .as_str()
                .map(|dir| self.client.policy.redact_text(dir));
        }
        let hook = if before { "before_tool" } else { "after_tool" };
        let event = HookEvent {
            hook: hook.into(),
            turn_id: turn.id.clone(),
            consumer_id: id.into(),
        };
        let Ok(reply) = self
            .peer
            .hook_event(event, &self.credential, deadline)
            .await
        else {
            return self
                .client
                .respond(id, json!({}), crate::host::deadline())
                .await;
        };
        let context = reply.context;
        let response = if context.is_empty() {
            json!({})
        } else {
            let text = session::with_claimed_context("", &context, "Claude")?;
            json!({"hookSpecificOutput":{"hookEventName":name,"additionalContext":text.strip_suffix("\n\n").unwrap_or(&text)}})
        };
        self.client.respond(id, response, deadline).await?;
        let mut data = json!({"turn_id":turn.id,"native_tool_id":tool_id,"tool":tool.name});
        if let Some(op) = operation {
            data["operation"] = json!(op);
        }
        if success
            && operation == Some("write")
            && let Some(path) = &tool.path
        {
            data["edit_path"] = json!(path);
        } else if !success && let Some(ContextEditPath::Relative { path }) = &tool.path {
            data["path"] = json!(path.chars().take(512).collect::<String>());
        }
        if context.is_empty() {
            data["consumer_id"] = json!(id);
        }
        let kind = if before {
            "hook.before_tool"
        } else if !context.is_empty() {
            "hook.after_tool"
        } else {
            turn.empty_hooks += 1;
            if data["edit_path"].is_null() {
                return Ok(());
            }
            "tool.file.edited"
        };
        self.emit(kind, id, data).await
    }
}

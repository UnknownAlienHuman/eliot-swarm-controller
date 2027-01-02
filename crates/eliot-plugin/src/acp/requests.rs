use super::*;
use agent_client_protocol_schema::{
    CreateElicitationRequest, CreateElicitationResponse, ElicitationAcceptAction,
    ElicitationAction as Action, ElicitationContentValue as Answer, ElicitationMode,
    ElicitationPropertySchema as Field, ElicitationSchema, EnumOption, MultiSelectItems,
    PermissionOption, PermissionOptionKind as Kind, RequestPermissionOutcome as Outcome,
    RequestPermissionRequest, RequestPermissionResponse, SelectedPermissionOutcome,
};
use eliot_core::requests::{
    AnswerArgs, ApprovalArgs, ApprovalChoice, ApprovalDecision, ApprovalRequest, Question,
    QuestionKind, QuestionOption, QuestionRequest,
};
use std::collections::BTreeMap;

pub(super) struct PendingNativeRequest {
    // Take before writing. Only a definite no-write makes an answer repeatable.
    native: Option<Value>,
    turn: String,
    offer: Offer,
}
enum Offer {
    Permission(Vec<PermissionOption>),
    Form(ElicitationSchema),
}

fn permission(selected: Option<&PermissionOption>) -> Value {
    let outcome = selected.map_or(Outcome::Cancelled, |o| {
        Outcome::Selected(SelectedPermissionOutcome::new(o.option_id.clone()))
    });
    json!(RequestPermissionResponse::new(outcome))
}

fn decision(kind: &Kind) -> Option<ApprovalDecision> {
    match kind {
        Kind::AllowOnce | Kind::AllowAlways => Some(ApprovalDecision::Approve),
        Kind::RejectOnce | Kind::RejectAlways => Some(ApprovalDecision::Deny),
        _ => None,
    }
}

fn choose<'a>(
    options: &'a [PermissionOption],
    approve: bool,
    choice: Option<&str>,
) -> Option<&'a PermissionOption> {
    options
        .iter()
        .filter(|o| {
            decision(&o.kind)
                == Some(if approve {
                    ApprovalDecision::Approve
                } else {
                    ApprovalDecision::Deny
                })
                && choice.is_none_or(|id| id == o.option_id.0.as_ref())
        })
        .min_by_key(|o| matches!(o.kind, Kind::AllowAlways | Kind::RejectAlways))
}

fn options(values: &[String], titled: &[EnumOption]) -> Vec<QuestionOption> {
    values
        .iter()
        .map(|id| QuestionOption {
            id: id.clone(),
            label: id.clone(),
            description: None,
        })
        .chain(titled.iter().map(|o| QuestionOption {
            id: o.value.clone(),
            label: o.title.clone(),
            description: None,
        }))
        .collect()
}

fn question(
    id: &str,
    field: &Field,
    message: &str,
    required: bool,
    policy: &SecretPolicy,
) -> Option<Question> {
    use QuestionKind::*;
    let mut choices = Vec::new();
    let (mut min, mut max) = (None, None);
    let (kind, title, detail) = match field {
        Field::String(f) => {
            choices = options(
                f.enum_values.as_deref().unwrap_or_default(),
                f.one_of.as_deref().unwrap_or_default(),
            );
            (
                if choices.is_empty() { Text } else { Single },
                &f.title,
                &f.description,
            )
        }
        Field::Array(f) => {
            choices = match &f.items {
                MultiSelectItems::Untitled(i) => options(&i.values, &[]),
                MultiSelectItems::Titled(i) => options(&[], &i.options),
                _ => return None,
            };
            if choices.is_empty() {
                return None;
            }
            min = f.min_items;
            max = f.max_items;
            (Multiple, &f.title, &f.description)
        }
        Field::Number(f) => (Number, &f.title, &f.description),
        Field::Integer(f) => (Number, &f.title, &f.description),
        Field::Boolean(f) => (Boolean, &f.title, &f.description),
        _ => return None,
    };
    let detail = match (required, detail) {
        (true, Some(s)) => format!("Required. {s}"),
        (true, None) => "Required".into(),
        _ => detail.clone().unwrap_or_default(),
    };
    Some(Question {
        id: id.into(),
        kind,
        title: title.clone(),
        prompt: Some(policy.redact_bounded(&format!("{message} {detail}"), MAX_TOOL_TITLE_BYTES)),
        options: choices,
        free_entry: kind == Text,
        is_secret: false,
        min_selections: min,
        max_selections: max,
    })
}

fn within<T: PartialOrd>(n: T, min: Option<T>, max: Option<T>) -> bool {
    min.is_none_or(|m| n >= m) && max.is_none_or(|m| n <= m)
}

fn answer(field: &Field, values: Vec<String>) -> Option<Answer> {
    let matches = |opts: &[EnumOption], s: &str| opts.iter().any(|o| o.value == s);
    if let Field::Array(f) = field {
        if values.is_empty() || !within(values.len() as u64, f.min_items, f.max_items) {
            return None;
        }
        return values
            .iter()
            .all(|v| match &f.items {
                MultiSelectItems::Untitled(i) => i.values.contains(v),
                MultiSelectItems::Titled(i) => matches(&i.options, v),
                _ => false,
            })
            .then_some(Answer::StringArray(values));
    }
    let [v] = values.as_slice() else {
        return None;
    };
    match field {
        Field::String(f)
            if within(v.chars().count() as u32, f.min_length, f.max_length)
                && f.enum_values.as_ref().is_none_or(|opts| opts.contains(v))
                && f.one_of.as_ref().is_none_or(|opts| matches(opts, v)) =>
        {
            Some(Answer::String(v.clone()))
        }
        Field::Boolean(_) => Some(Answer::Boolean(v.parse().ok()?)),
        Field::Integer(f) => {
            let n = v.parse().ok()?;
            within(n, f.minimum, f.maximum).then_some(Answer::Integer(n))
        }
        Field::Number(f) => {
            let n = v.parse::<f64>().ok()?;
            (n.is_finite() && within(n, f.minimum, f.maximum)).then_some(Answer::Number(n))
        }
        _ => None,
    }
}

impl Offer {
    fn reply(&self, verb: &str, args: &Value) -> Option<Value> {
        match self {
            Self::Permission(options) if matches!(verb, "approve" | "deny") => {
                let args = ApprovalArgs::parse(args).ok()?;
                let approve = verb == "approve";
                if args.feedback.is_some()
                    || (approve
                        && args.choice_id.is_none()
                        && super::super::vendor::extensions().is_some())
                {
                    return None;
                }
                Some(permission(Some(choose(
                    options,
                    approve,
                    args.choice_id.as_deref(),
                )?)))
            }
            Self::Form(_) if verb == "deny" => {
                Some(json!(CreateElicitationResponse::new(Action::Decline)))
            }
            Self::Form(schema) if verb == "answer" => {
                let answers = AnswerArgs::parse(args).ok()?.answers;
                if schema
                    .required
                    .iter()
                    .flatten()
                    .any(|k| !answers.contains_key(k))
                {
                    return None;
                }
                let mut content = BTreeMap::new();
                for (key, a) in answers {
                    let field = schema.properties.get(&key)?;
                    content.insert(key, answer(field, a.answers)?);
                }
                Some(json!(CreateElicitationResponse::new(Action::Accept(
                    ElicitationAcceptAction::new().content(content)
                ))))
            }
            _ => None,
        }
    }
}

fn request_event(id: &str, kind: &str) -> Result<String> {
    let v = super::super::vendor::vendor();
    request_event_id(id, kind, v.id_prefix, v.label)
}

impl State {
    fn permission_data(
        &self,
        params: &Value,
        turn: &str,
    ) -> Option<(Offer, Value, Option<ToolCallUpdate>)> {
        let ask = RequestPermissionRequest::deserialize(params).ok()?;
        if !self.valid_tool_id(&ask.tool_call.tool_call_id.0, turn) {
            return None;
        }
        let f = &ask.tool_call.fields;
        let mut summary = f.title.clone().unwrap_or_else(|| "ACP tool call".into());
        if let Some(name) = params["toolCall"]["name"].as_str() {
            summary.push_str(&format!("; tool: {name}"));
        }
        if let Some(kind) = params["toolCall"]["kind"].as_str() {
            summary.push_str(&format!("; kind: {kind}"));
        }
        let input = &params["toolCall"]["rawInput"];
        if !input.is_null() {
            let raw = input
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| input.to_string());
            summary.push_str(&format!(
                "; input: {}",
                self.policy.redact_bounded(&raw, 2048)
            ));
        }
        let choices: Vec<_> = ask
            .options
            .iter()
            .filter(|o| !o.option_id.0.trim().is_empty())
            .filter_map(|o| {
                Some(ApprovalChoice {
                    id: o.option_id.to_string(),
                    label: o.name.clone(),
                    decision: decision(&o.kind)?,
                    feedback_allowed: false,
                    scope: None,
                })
            })
            .collect();
        if choices.is_empty() {
            return None;
        }
        let details = ApprovalRequest {
            summary: self.policy.redact_text(&summary),
            choices,
            feedback_allowed: false,
            guard_refusal: None,
        };
        let mut data = json!({"kind":"approval","details":details});
        if (f.kind == Some(ToolKind::Execute) || params["toolCall"]["name"] == "run_command")
            && let Some(command) = input
                .get("command")
                .or_else(|| input.get("CommandLine"))
                .unwrap_or(input)
                .as_str()
        {
            data[eliot_core::COMMAND_GUARD_CONTEXT_FIELD] = json!({"commands":[command]});
        }
        Some((Offer::Permission(ask.options), data, Some(ask.tool_call)))
    }

    fn form_data(&self, params: &Value) -> Option<(Offer, Value, Option<ToolCallUpdate>)> {
        if self.policy.contains_native_secret(&params.to_string()) {
            return None;
        }
        let mut wire = params.clone();
        // OpenCode's oneOf may omit the implicit string type.
        for field in wire
            .get_mut("requestedSchema")?
            .get_mut("properties")?
            .as_object_mut()?
            .values_mut()
        {
            if field["type"].is_null() && field["oneOf"].is_array() {
                field["type"] = json!("string");
            }
        }
        let ask: CreateElicitationRequest = serde_json::from_value(wire).ok()?;
        let ElicitationMode::Form(form) = ask.mode else {
            return None;
        };
        let schema = form.requested_schema;
        let mut questions = schema
            .properties
            .iter()
            .map(|(id, f)| {
                question(
                    id,
                    f,
                    &ask.message,
                    schema
                        .required
                        .as_ref()
                        .is_some_and(|keys| keys.contains(id)),
                    &self.policy,
                )
            })
            .collect::<Option<Vec<_>>>()?;
        if questions.is_empty() {
            return None;
        }
        // The schema crate's EnumOption only models const/title.
        for q in &mut questions {
            let field = &params["requestedSchema"]["properties"][&q.id];
            let variants = field["oneOf"]
                .as_array()
                .or_else(|| field["items"]["anyOf"].as_array());
            for (o, v) in q.options.iter_mut().zip(variants.into_iter().flatten()) {
                o.description = v["description"].as_str().map(str::to_owned);
            }
        }
        let data = json!({"kind":"question","details":QuestionRequest{questions}});
        (!self.policy.contains_sensitive_output(&data.to_string())).then_some((
            Offer::Form(schema),
            data,
            None,
        ))
    }

    pub(super) async fn open_request(
        &mut self,
        client: &AcpChannel,
        id: Value,
        mut params: Value,
        form: bool,
    ) -> Result<()> {
        let cancel = if form {
            json!(CreateElicitationResponse::new(Action::Cancel))
        } else {
            permission(None)
        };
        let send = |result| client.respond(id.clone(), result, Instant::now() + EVENT_DEADLINE);
        let Some(p) = &self.pending else {
            return send(cancel).await;
        };
        if !self.writable()
            || self.compacting()
            || p.cancellation.is_some()
            || params["sessionId"] != self.conversation
            || self.pending_requests.len() >= 16
        {
            return send(cancel).await;
        }
        if self
            .pending_requests
            .values()
            .any(|r| r.native.as_ref() == Some(&id))
        {
            return Ok(());
        }
        let turn = p.turn.clone();
        let parsed = if form {
            self.form_data(&params)
        } else {
            if let Some(options) = params.get_mut("options").and_then(Value::as_array_mut) {
                options.retain(|o| Kind::deserialize(&o["kind"]).is_ok());
            }
            self.permission_data(&params, &turn)
        };
        let Some((offer, mut data, tool)) = parsed else {
            send(cancel).await?;
            return if form {
                Ok(())
            } else {
                self.record_coverage_gap("Invalid ACP permission request", FAMILIES)
                    .await
            };
        };
        let refusal = match &offer {
            Offer::Permission(options) => {
                permission(options.iter().find(|o| o.kind == Kind::RejectOnce))
            }
            Offer::Form(_) => cancel,
        };
        let request_id = format!(
            "{}-request-{}",
            super::super::vendor::vendor().id_prefix,
            Ulid::generate()
        );
        if self.task_attempt {
            send(refusal).await?;
            self.associate().await?;
            let message = if form {
                "Task cannot request an interactive answer"
            } else {
                "Task permissions are fixed. Use an allowed tool or report the blocker."
            };
            return self
                .commit(
                    "turn.notice",
                    &turn,
                    &request_id,
                    json!({"turn_id":turn,"kind":"error","message":message}),
                )
                .await;
        }
        data["request_id"] = json!(request_id);
        data["turn_id"] = json!(turn);
        if let Some(command) = &p.command {
            data["command_id"] = json!(command);
        }
        if self.policy.contains_payload_secret(&data) || data.to_string().len() > MAX_EVENT_BYTES {
            return send(refusal).await;
        }
        self.associate().await?;
        let guard = self
            .source()
            .commit_request_event(request_event(&request_id, "request.opened")?, data)
            .await?;
        if guard.is_some() {
            send(refusal).await?;
            return self.finish_request(&request_id, &turn, None).await;
        }
        if let Some(tool) = tool {
            self.seed_tool(tool, &params["toolCall"]);
        }
        self.pending_requests.insert(
            request_id,
            PendingNativeRequest {
                native: Some(id),
                turn,
                offer,
            },
        );
        Ok(())
    }

    pub(crate) fn latch_cancellation(&mut self, command: &str, turn: Option<&str>) {
        if let Some(p) = self
            .pending
            .as_mut()
            .filter(|p| turn.is_none_or(|id| id == p.turn))
        {
            p.cancellation = Some(command.into());
        }
    }
    pub(super) fn cancellation_for_pending(&self) -> Option<&str> {
        self.pending.as_ref()?.cancellation.as_deref()
    }

    pub(crate) fn retain_unknown_reply(&mut self, id: &str, _command: &str) {
        if let Some(r) = self.pending_requests.get_mut(id) {
            r.native = None;
        }
    }
    pub(crate) async fn reply_request(
        &mut self,
        command: &str,
        id: &str,
        turn: &str,
        verb: &str,
        args: &Value,
        client: &AcpChannel,
    ) -> Result<Value> {
        if !self.writable() {
            return Ok(unknown_control("ACP session unavailable"));
        }
        if self.active_turn() != Some(turn) || self.cancellation_for_pending().is_some() {
            return Ok(rejected_control("Turn ended or cancelled"));
        }
        let Some(r) = self.pending_requests.get_mut(id).filter(|r| r.turn == turn) else {
            return Ok(rejected_control("Request no longer pending"));
        };
        let Some(result) = r.offer.reply(verb, args) else {
            return Ok(rejected_control(
                "Choose a matching offered option or answer the ACP form",
            ));
        };
        if self.policy.contains_native_secret(&result.to_string()) {
            return Ok(rejected_control("Answer contains a credential"));
        }
        let Some(native) = r.native.take() else {
            return Ok(unknown_control("Answer may already have been sent"));
        };
        if let Err(e) = client
            .respond(native.clone(), result, Instant::now() + EVENT_DEADLINE)
            .await
        {
            if crate::session::native_no_write(e.code.as_str()) {
                r.native = Some(native);
                return Ok(rejected_control("Answer not sent"));
            }
            return Ok(unknown_control("Answer delivery unknown"));
        }
        self.finish_request(id, turn, Some(command)).await?;
        Ok(json!({"state":"applied","command_id":command,"request_id":id,"turn_id":turn}))
    }

    async fn finish_request(&mut self, id: &str, turn: &str, command: Option<&str>) -> Result<()> {
        let mut data = json!({"request_id":id,"turn_id":turn});
        let kind = if let Some(command) = command {
            data["command_id"] = json!(command);
            "request.resolved"
        } else {
            "request.closed"
        };
        self.source()
            .commit_event(kind, request_event(id, kind)?, data)
            .await?;
        self.pending_requests.remove(id);
        Ok(())
    }

    pub(crate) async fn answer_pending_cancelled(
        &mut self,
        client: &AcpChannel,
        _command: &str,
        turn: Option<&str>,
    ) {
        for id in self.pending_requests.keys().cloned().collect::<Vec<_>>() {
            let r = self.pending_requests.get_mut(&id).unwrap();
            if turn.is_some_and(|t| r.turn != t) {
                continue;
            }
            let Some(native) = r.native.take() else {
                continue;
            };
            let result = match r.offer {
                Offer::Permission(_) => permission(None),
                Offer::Form(_) => json!(CreateElicitationResponse::new(Action::Cancel)),
            };
            let turn = r.turn.clone();
            if client
                .respond(native, result, Instant::now() + EVENT_DEADLINE)
                .await
                .is_ok()
            {
                let _ = self.finish_request(&id, &turn, None).await;
            }
        }
    }
    pub(crate) async fn close_pending_requests(&mut self, turn: Option<&str>) -> Result<()> {
        while let Some((id, r)) = self
            .pending_requests
            .iter()
            .find(|(_, r)| turn.is_none_or(|t| r.turn == t))
        {
            self.finish_request(&id.clone(), &r.turn.clone(), None)
                .await?;
        }
        Ok(())
    }
}

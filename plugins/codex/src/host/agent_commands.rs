use super::*;
use eliot_core::{CompactionFailure, CompactionFailureStage};

fn compact_failure(
    id: &str,
    stage: CompactionFailureStage,
    message: &str,
    secrets: &SecretPolicy,
) -> Value {
    let mut result = json!({
        "command_id":id, "state":"failed", "compaction":{"completed":false},
        "compaction_failure":CompactionFailure{stage,message:secrets.redact_bounded(message.trim(),768)},
    });
    if crate::native::types::history_missing_tool_output(message) {
        result["native_session_failure"] =
            json!(eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT);
    }
    result
}

async fn compact_terminal(rx: &mut watch::Receiver<Value>) -> Result<Value> {
    rx.wait_for(|turn| {
        matches!(
            turn["status"].as_str(),
            Some("completed" | "failed" | "interrupted")
        )
    })
    .await
    .map(|turn| turn.clone())
    .map_err(|_| Error::new(ErrorCode::Unknown, "Codex stopped during compaction"))
}

pub(super) fn input(text: &str) -> Vec<Value> {
    let mut items = Vec::new();
    let mut start = 0;
    let mut end = 0;
    for line in text.split_inclusive('\n') {
        let offset = end;
        end += line.len();
        let uri = line.trim();
        if uri.starts_with("data:image/")
            && uri.contains(";base64,")
            && !uri.contains(char::is_whitespace)
        {
            if start < offset {
                items.push(json!({"type":"text","text":&text[start..offset]}));
            }
            items.push(json!({"type":"image","url":uri}));
            start = offset + line.len();
        }
    }
    if start < text.len() || items.is_empty() {
        items.push(json!({"type":"text","text":&text[start..]}));
    }
    items
}

impl CodexPlugin {
    fn command_session(&mut self, params: &AgentCommandParams) -> Result<&mut AgentSession> {
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex session is not running"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if params.verb != AgentCommandVerb::Interrupt && session.phase != SessionPhase::Ready {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex session is not ready",
            ));
        }
        Ok(session)
    }

    // Only the start RPC is synchronous. Keep the original reply open until
    // turn/completed, including when an interrupt arrives in the meantime.
    pub(super) async fn compact(
        &mut self,
        request: &RpcRequest,
        peer: &PeerClient,
    ) -> Result<Option<Value>> {
        let params: AgentCommandParams = decode(&request.params, "Invalid Codex compact")?;
        let session = self.command_session(&params)?;
        let mut events = session.events.state.lock().await;
        if events.status.active_turn_id.is_some() || events.compaction.is_some() {
            return Ok(Some(rejected_control(
                "Codex compact requires an idle thread",
            )));
        }
        let id = params.command_id;
        let secrets = SecretPolicy::new(session.secrets.iter());
        let until = Instant::now() + rpc_timeout();
        let result = session
            .native_client
            .call(
                &crate::settings::load_or_defaults()
                    .protocol
                    .thread_compact_start_method,
                json!({"threadId":session.thread_id}),
                until,
            )
            .await;
        if let Err(error) = result {
            if error.code != ErrorCode::NativeRejected {
                return Err(error);
            }
            return Ok(Some(compact_failure(
                &id,
                CompactionFailureStage::NativeReply,
                &error.message,
                &secrets,
            )));
        }
        let (tx, mut rx) = watch::channel(Value::Null);
        events.compaction = Some(tx);
        let peer = peer.clone();
        let rpc_id = request.id.clone();
        tokio::spawn(async move {
            let result = compact_terminal(&mut rx).await.map(|turn| {
                let mut result = if turn["status"] == "completed" {
                    json!({"state":"applied","command_id":id,"compaction":{"completed":true}})
                } else {
                    let message = turn["error"]["message"].as_str().unwrap_or(
                        if turn["status"] == "interrupted" {
                            "Codex compaction interrupted"
                        } else {
                            "Codex compaction failed"
                        },
                    );
                    compact_failure(&id, CompactionFailureStage::NativeEvent, message, &secrets)
                };
                result["compaction"]["receipt_id"] = turn["id"].clone();
                result
            });
            let _ = peer
                .respond(rpc_id, result, Instant::now() + rpc_timeout())
                .await;
        });
        Ok(None)
    }

    pub(super) async fn command(&mut self, raw: &Value) -> Result<Value> {
        use AgentCommandVerb::*;
        let params: AgentCommandParams = decode(raw, "Invalid Codex command")?;
        let session = self.command_session(&params)?;
        let thread = session
            .thread_id
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "No Codex thread"))?;
        let id = &params.command_id;
        let client = &session.native_client;
        let deadline = Instant::now() + rpc_timeout();
        // The stdio router receives replies independently. Keep notifications queued
        // until turn/start has associated the returned ID with this command.
        let mut events = session.events.state.lock().await;
        let active = events.status.active_turn_id.as_deref();
        match params.verb {
            Send => {
                if let Some(reason) = &events.status.failure {
                    return Err(Error::new(ErrorCode::NativeNotDispatched, reason.clone())
                        .with_where(crate::capabilities::SEND_SOURCE_GATE_LOCATION)
                        .with_origin(
                            eliot_core::FailureOrigin::Swarm,
                            crate::capabilities::SEND_SOURCE_GATE_EVIDENCE,
                        ));
                }
                if active.is_some() || events.compaction.is_some() {
                    return Err(Error::new(ErrorCode::NativeNotDispatched, "Codex is busy"));
                }
                let text = params
                    .input_text()
                    .ok_or_else(|| Error::new(ErrorCode::Invalid, "Missing Codex input"))?;
                let text = with_claimed_context(text, &params.context, "Codex")?;
                let model = params
                    .model_override
                    .as_ref()
                    .unwrap_or(&session.selected_model);
                let effort = params
                    .effort_override
                    .or_else(|| session.selected_effort.clone());
                let native_effort = effort.clone().or_else(|| session.native_effort.clone());
                if let Some(program) = session.cyber_access_program
                    && model != &session.selected_model
                {
                    require_cyber_access_program(
                        &discover_models(client).await?,
                        Some(model),
                        program,
                    )?;
                }
                let settings = crate::settings::load_or_defaults();
                let request = NativeTurnStartParams {
                    thread_id: thread.to_owned(),
                    input: input(&text),
                    model: Some(model.clone()),
                    effort,
                    collaboration_mode: session.collaboration_mode.map(|mode| {
                        NativeCollaborationMode {
                            mode: settings.dictionaries.collaboration_modes[mode as usize].clone(),
                            settings: NativeCollaborationSettings {
                                model: model.clone(),
                                reasoning_effort: native_effort.clone(),
                                developer_instructions: None,
                            },
                        }
                    }),
                    cyber_access_program: session.cyber_access_program,
                    client_user_message_id: Some(id.clone()),
                };
                let response = match client
                    .call(
                        &settings.protocol.turn_start_method,
                        json!(request),
                        deadline,
                    )
                    .await
                {
                    Ok(value) => value,
                    Err(error)
                        if native_no_write(error.code.as_str())
                            || matches!(
                                error.code,
                                ErrorCode::NativeRejected | ErrorCode::FrameTooLarge
                            ) =>
                    {
                        let mut result = json!({"state":"rejected","reason":error.message});
                        if crate::native::types::history_missing_tool_output(&error.message) {
                            result["native_session_failure"] =
                                json!(eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT);
                        }
                        return Ok(result);
                    }
                    Err(error) => {
                        session.phase = SessionPhase::Unknown;
                        return Err(error.with_code(ErrorCode::Unknown));
                    }
                };
                let turn: String = decode(&response["turn"]["id"], "Codex omitted the turn ID")?;
                let mut result = json!({"state":"applied","turn_id":turn});
                let (sent_model, sent_effort) = if let Some(rev) = params.config_revision {
                    result["config_revision"] = json!(rev);
                    result["model"] = json!(model);
                    result["effort"] = json!(native_effort);
                    (Some(model.clone()), native_effort)
                } else {
                    (None, None)
                };
                let published = events
                    .associate_turn(id.clone(), turn, sent_model, sent_effort)
                    .await?;
                drop(events);
                timeout_at(deadline, published).await.map_err(|_| {
                    Error::new(ErrorCode::Unknown, "Codex turn publication timed out")
                })??;
                Ok(result)
            }
            Interrupt | Steer | Inject => {
                let turn = params.turn_id.as_deref().or_else(|| {
                    (params.verb == Interrupt && params.owner_control)
                        .then_some(active)
                        .flatten()
                });
                if turn.is_none() && params.verb == Interrupt && params.owner_control {
                    let Some(compact) = &events.compaction else {
                        return eliot_plugin::session::idle_interrupt_result(id, true);
                    };
                    // Manual compaction has a native turn but no Swarm turn.
                    let mut rx = compact.subscribe();
                    drop(events);
                    let until = Instant::now()
                        + Duration::from_secs(
                            crate::settings::load_or_defaults()
                                .timeouts
                                .interrupt_confirm_secs,
                        );
                    return timeout_at(until, async {
                        let started = rx
                            .wait_for(|t| t["id"].is_string())
                            .await
                            .map_err(runtime_connection_closed)?
                            .clone();
                        if started["status"] == "inProgress" {
                            client
                                .call(
                                    &crate::settings::load_or_defaults()
                                        .protocol
                                        .turn_interrupt_method,
                                    json!({"threadId":thread,"turnId":started["id"]}),
                                    until,
                                )
                                .await?;
                        }
                        let terminal = compact_terminal(&mut rx).await?;
                        Ok(json!({"state":"applied","command_id":id,"turn_id":null,
                            "native_turn_id":terminal["id"],"interrupt_confirmed":true}))
                    })
                    .await
                    .map_err(|_| {
                        Error::new(ErrorCode::Unknown, "Codex compaction interrupt timed out")
                    })?;
                }
                if turn.is_none() || turn != active {
                    return Ok(rejected_control("Codex turn is no longer active"));
                }
                let (method, request, state) = if params.verb == Interrupt {
                    (
                        Box::leak(
                            crate::settings::load_or_defaults()
                                .protocol
                                .turn_interrupt_method
                                .into_boxed_str(),
                        ) as &str,
                        json!({"threadId":thread,"turnId":turn}),
                        "acknowledged",
                    )
                } else {
                    let text = params.input_text().ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "Missing Codex steer text")
                    })?;
                    if session
                        .secrets
                        .iter()
                        .any(|v| !v.is_empty() && text.contains(v))
                    {
                        return Err(Error::new(
                            ErrorCode::SecretInPayload,
                            "Secret in steer text",
                        ));
                    }
                    (
                        Box::leak(
                            crate::settings::load_or_defaults()
                                .protocol
                                .turn_steer_method
                                .into_boxed_str(),
                        ) as &str,
                        json!({"threadId":thread,"expectedTurnId":turn,"input":input(text)}),
                        "applied",
                    )
                };
                let turn = turn.map(str::to_owned);
                drop(events);
                match client.call(method, request, deadline).await {
                    Ok(_) => Ok(json!({"state":state,"command_id":id,"turn_id":turn})),
                    Err(e)
                        if native_no_write(e.code.as_str())
                            || e.code == ErrorCode::NativeRejected =>
                    {
                        Ok(rejected_control(&e.message))
                    }
                    Err(e) => Ok(unknown_control(&e.message)),
                }
            }
            Approve | Deny | Answer => {
                let (turn, request) = request_reply_ids(&params, "Codex")?;
                events
                    .reply_request(id, request, turn, params.verb.as_str(), &params.args)
                    .await
            }
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Unsupported Codex command",
            )),
        }
    }
}

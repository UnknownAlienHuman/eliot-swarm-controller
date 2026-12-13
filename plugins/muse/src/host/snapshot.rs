use super::*;
use crate::native::requests::describe_request;
use crate::native::types::NativeSession;
use eliot_plugin::AgentSnapshotParams;
use eliot_plugin::session::unknown_snapshot;

impl MusePlugin {
    pub(super) async fn snapshot(&mut self, raw: &Value) -> Result<Value> {
        let params: AgentSnapshotParams = decode(raw, "Muse agent.snapshot params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Muse",
        )?;
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Muse Agent session is not retained"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        if session.stop_command_id.as_deref() == Some(params.command_id.as_str())
            && session.phase == SessionPhase::Stopped
            && params.turn_id.is_none()
        {
            let event_status = session.events.status();
            let native_ref = session
                .session_id
                .clone()
                .or_else(|| event_status.session_id.clone());
            return Ok(json!({
                "agent_id": params.agent_id,
                "generation": params.generation,
                "command_id": params.command_id,
                "state": "stopped",
                "native_scope": session.native_scope,
                "native_ref": native_ref,
                "active_turn": null,
                "last_turn": event_status.last_turn,
                "turn_evidence": null,
                "batch_unknown": event_status.batch_unknown,
                "source_unknown": event_status.source_unknown,
            }));
        }
        let event_status = session.events.status();
        // Store binds an explicit turn. The one current native binding
        // covers readback if the association acknowledgement was lost.
        let turn_id = if params.turn_id.is_some() {
            params.turn_id.clone()
        } else if let Some(input) = event_status
            .input
            .as_ref()
            .filter(|input| input.command_id == params.command_id)
        {
            session
                .read_input(input, Instant::now() + RPC_TIMEOUT)
                .await?
        } else {
            None
        };
        if turn_id.is_none()
            && session.start_command_id != params.command_id
            && session.stop_command_id.as_deref() != Some(params.command_id.as_str())
            && session.configure_operation_id.as_deref() != Some(params.command_id.as_str())
        {
            return unknown_snapshot(&params, "Muse command identity is not retained");
        }
        if session.phase == SessionPhase::Stopped {
            return unknown_snapshot(
                &params,
                "Muse native process is stopped; native readback is unavailable",
            );
        }
        let Some(session_id) = session
            .session_id
            .as_deref()
            .or(event_status.session_id.as_deref())
        else {
            return unknown_snapshot(&params, "Muse session identity was not acknowledged");
        };
        read_live_snapshot(session, &params, session_id, turn_id.as_deref()).await
    }
}

async fn read_live_snapshot(
    session: &AgentSession,
    params: &AgentSnapshotParams,
    session_id: &str,
    turn_id: Option<&str>,
) -> Result<Value> {
    let raw = match read_owned_session_value(
        &session.native_client,
        session_id,
        Instant::now() + RPC_TIMEOUT,
    )
    .await
    {
        Ok(raw) => raw,
        Err(_) => {
            return view_unknown_snapshot(
                session,
                params,
                "Muse session/read did not prove the exact owned session",
            );
        }
    };
    if session.configure_operation_id.as_deref() == Some(&params.command_id)
        && !crate::events::session_read_proves_idle(&raw, session_id)
    {
        return view_unknown_snapshot(
            session,
            params,
            "Muse configure readback requires exact idle session evidence",
        );
    }
    let explicit_idle = raw.pointer("/session/activeTurnId") == Some(&Value::Null);
    let readback: NativeSessionReadResult = serde_json::from_value(raw).map_err(|_| {
        Error::new(
            ErrorCode::NativeReadback,
            "Muse session/read response was invalid",
        )
    })?;
    let event_status = session.events.status();
    let mut last_turn = if let Some(turn_id) = turn_id {
        let exact_running = readback.session.status == "running"
            && readback.session.active_turn_id.as_deref() == Some(turn_id);
        if !(exact_running || (readback.session.status == "idle" && explicit_idle)) {
            return view_unknown_snapshot(
                session,
                params,
                "Muse session/read did not prove the exact turn was idle or active",
            );
        }
        let retained_command_id = if event_status.active_turn_id.as_deref() == Some(turn_id) {
            Some(event_status.active_command_id.clone())
        } else if let Some(last_turn) = event_status
            .last_turn
            .as_ref()
            .filter(|last_turn| last_turn.turn_id == turn_id)
        {
            Some(last_turn.command_id.clone())
        } else {
            event_status
                .input
                .as_ref()
                .filter(|input| input.turn_id.as_deref() == Some(turn_id))
                .map(|input| Some(input.command_id.clone()))
        };
        let command_id = match retained_command_id {
            Some(Some(command_id)) if command_id == params.command_id => Some(command_id),
            Some(None) if params.command_id == session.start_command_id => None,
            Some(_) => {
                return view_unknown_snapshot(
                    session,
                    params,
                    "Muse snapshot command did not match the exact retained turn binding",
                );
            }
            None if params.command_id != session.start_command_id => {
                Some(params.command_id.clone())
            }
            None => {
                return view_unknown_snapshot(
                    session,
                    params,
                    "Muse native turn binding is not retained for commandless readback",
                );
            }
        };
        match read_owned_turn(
            &session.native_client,
            session_id,
            turn_id,
            command_id,
            readback.session.active_turn_id.as_deref(),
            &session.secrets,
        )
        .await
        {
            Ok(Some(facts)) => Some(facts),
            _ => {
                return view_unknown_snapshot(
                    session,
                    params,
                    "Muse readback did not prove the exact requested turn",
                );
            }
        }
    } else {
        None
    };
    let event_status = session.events.status();
    if let Some(facts) = &mut last_turn
        && let Some((_, reason)) = event_status
            .model_mismatch
            .as_ref()
            .filter(|(turn, _)| turn == &facts.turn_id)
    {
        facts.final_text = None;
        facts.native_error = Some(reason.clone());
        if facts.terminal {
            facts.status = Some("failed".to_owned());
        }
    }
    let result_known = last_turn
        .as_ref()
        .is_some_and(|turn| turn.final_text.is_some());
    let turn_evidence = last_turn.as_ref().map(|turn| {
        if turn.terminal {
            "session/read+view/page"
        } else {
            "session/read"
        }
    });
    Ok(json!({
        "agent_id": params.agent_id, "generation": params.generation,
        "command_id": params.command_id, "state": session_state(&readback.session),
        "native_scope": session.native_scope, "native_ref": session_id,
        "native_model": readback.session.model_id,
        "active_turn": readback.session.active_turn_id,
        "last_turn": last_turn, "turn_evidence": turn_evidence,
        "native_exit": event_status.native_exit,
        "batch_unknown": event_status.batch_unknown,
        "source_unknown": event_status.source_unknown || readback.history.unavailable_reason().is_some(),
        "result_known": result_known,
    }))
}

fn view_unknown_snapshot(
    session: &AgentSession,
    params: &AgentSnapshotParams,
    reason: &str,
) -> Result<Value> {
    let mut snapshot = unknown_snapshot(params, reason)?;
    snapshot["native_scope"] = json!(session.native_scope);
    snapshot["native_ref"] = json!(session.session_id);
    snapshot["active_turn"] = json!(session.events.status().active_turn_id);
    snapshot["turn_evidence"] = Value::Null;
    snapshot["native_exit"] = json!(session.events.status().native_exit);
    snapshot["batch_unknown"] = json!(session.events.status().batch_unknown);
    Ok(snapshot)
}

fn session_state(session: &NativeSession) -> &'static str {
    match session.status.as_str() {
        "idle" => "idle",
        "running" => "busy",
        _ => "unknown",
    }
}

/// Adopt a resume late-joiner pointer set. The observation counter is
/// captured before the pull, the pulled full params are described
/// (shape-validated; turn liveness is checked when the event path applies
/// them), and the event path adopts what still binds — guarded so a newer
/// stream resolution always wins over this stale snapshot. Returns whether
/// the pull itself landed; adoption never fails the resume either way.
pub(super) async fn adopt_resume_snapshot(
    client: &NativeClient,
    events: &EventHandle,
    session_id: &str,
    pointers: &[crate::native::types::NativePendingRequestPointer],
) -> bool {
    let capture = events.status().observation;
    let expected = pointers
        .iter()
        .filter_map(|pointer| pointer.request_id())
        .filter(|id| !id.trim().is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let params = NativeApprovalListPendingParams {
        session_id: session_id.to_owned(),
    };
    let encoded = serde_json::to_value(params).unwrap_or(Value::Null);
    let pulled: Option<NativeApprovalListPendingResult> = client
        .call(
            "approval/listPending",
            encoded,
            Instant::now() + RPC_TIMEOUT,
        )
        .await
        .ok()
        .and_then(|value| serde_json::from_value(value).ok());
    let Some(pulled) = pulled else {
        let _ = events
            .adopt_pulled(Vec::new(), expected, capture, false)
            .await;
        return false;
    };
    let wanted = expected
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    let mut entries = Vec::new();
    let mut snapshot_had_undecodable = false;
    for approval in &pulled.approvals {
        if !wanted.contains(approval.approval_id.as_str()) {
            continue;
        }
        let raw = serde_json::to_value(approval).unwrap_or(Value::Null);
        // The pull is session-scoped but the binding is still verified: a
        // foreign-session entry fails describe and is skipped, never adopted.
        // Skipped entries are reported (the event path gaps them) instead of
        // silently dropped; adoption still never fails the resume.
        match describe_request("approval/request", &raw, session_id, &approval.turn_id) {
            Ok(entry) => entries.push(entry),
            Err(_) => snapshot_had_undecodable = true,
        }
    }
    for prompt in &pulled.user_inputs {
        if !wanted.contains(prompt.user_input_id.as_str()) {
            continue;
        }
        let raw = serde_json::to_value(prompt).unwrap_or(Value::Null);
        match describe_request("userInput/request", &raw, session_id, &prompt.turn_id) {
            Ok(entry) => entries.push(entry),
            Err(_) => snapshot_had_undecodable = true,
        }
    }
    let _ = events
        .adopt_pulled(entries, expected, capture, snapshot_had_undecodable)
        .await;
    true
}

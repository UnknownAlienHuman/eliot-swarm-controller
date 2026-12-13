use super::*;
use crate::events::{EventStatus, SendAssociation};
use crate::native::types::{NativeTurnStartParams, NativeTurnStartResult};
use eliot_plugin::session::with_claimed_context;

/// Time reserved at the end of an `agent.command` send budget to return
/// the typed rejection (k167b): proof reads share the request deadline
/// but must finish early enough that the rejection still settles
/// `rejected` instead of racing the daemon's 30 s `unknown`.
const SEND_REJECTION_RESERVE: std::time::Duration = std::time::Duration::from_secs(5);
/// Typed follow-up rejection while the host-scoped MCP startup-audit
/// latch stands (E47): MCP is disabled for this host's lifetime, so only
/// an Agent restart on a fresh native host can continue.
const MCP_AUDIT_DISABLED_REJECTION: &str = "Muse MCP startup audit failed; MCP is disabled for this runtime. Restart the Agent on the same worktree to continue with a fresh native host; turn/start was not dispatched.";

impl MusePlugin {
    /// Build one native `turn/start` request from the effective reasoning
    /// effort: the retained `configure` overlay or the frozen session
    /// value. The installed 1.4 schema carries effort per turn; the model
    /// switches live through `session/setModel` at configure time, and the
    /// association below reports the session-verified model so the readback
    /// follows the switch.
    fn turn_start_params(
        command_id: String,
        session_id: String,
        input: Vec<NativeTurnInputPart>,
        reasoning_effort: Option<String>,
    ) -> NativeTurnStartParams {
        NativeTurnStartParams {
            command_id,
            session_id,
            input,
            if_busy: "queue".to_owned(),
            reasoning_effort,
        }
    }

    /// Re-prove an idle send gate with a fresh exact `session/read` (k167b):
    /// the exact session, status `idle`, an explicitly null `activeTurnId`
    /// (#427), and a healthy history envelope. On proof the actor latch is
    /// cleared and re-read. Returns the fresh actor status only when every
    /// step proved; any failure is not idle, so the caller rejects instead
    /// of dispatching. All three reads share `proof_deadline`.
    async fn reprove_idle_send_gate(
        session: &mut AgentSession,
        proof_deadline: Instant,
    ) -> Option<EventStatus> {
        let owned = session.session_id.clone()?;
        if !session_read_proves_owned_idle(&session.native_client, &owned, proof_deadline).await {
            return None;
        }
        if !session
            .events
            .reestablish_idle_at(owned.clone(), proof_deadline)
            .await
            .unwrap_or(false)
        {
            return None;
        }
        session
            .events
            .view_readback_at(owned, None, proof_deadline)
            .await
            .ok()
    }

    pub(super) async fn send_command(
        &mut self,
        params: AgentCommandParams,
        task_send: Option<task::TaskInputSend<'_>>,
        deadline: Instant,
    ) -> Result<Value> {
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Muse Agent session has not started"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        if session.phase != SessionPhase::Ready {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse session or event source outcome is unresolved",
            ));
        }
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Muse send requires args.text"))?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Muse input exceeds 512 KiB",
            ));
        }
        // One request budget (k167b): every proof read below shares the
        // dispatch `deadline`, and proof reads stop at `proof_deadline`
        // so the typed rejection still returns before any native write.
        let proof_deadline = deadline
            .checked_sub(SEND_REJECTION_RESERVE)
            .unwrap_or(deadline);
        // Host-scoped MCP posture (E47): the owned host failed its MCP
        // startup audit, so MCP stays disabled for that host's lifetime.
        // Reject before any readback or dispatch; only a fresh host (an
        // Agent restart) clears the latch.
        if session.events.status().mcp_startup_audit_failed {
            return Ok(rejected_control(MCP_AUDIT_DISABLED_REJECTION));
        }
        if let Some(reason) = active_model_mismatch(&session.events.status()) {
            return Ok(rejected_control(reason));
        }
        // A fresh send has no native effect yet. Serialize this check behind
        // the event actor's queued facts/terminal commit, rather than using
        // its potentially older watch snapshot. A durable terminal recovered
        // after projection loss does not restore the live source.
        let session_id = session
            .session_id
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::Unknown, "Muse session identity is unresolved"))?;
        let mut event_status = match session
            .events
            .view_readback_at(session_id, None, proof_deadline)
            .await
        {
            Ok(status) => status,
            Err(_) => match Self::reprove_idle_send_gate(session, proof_deadline).await {
                Some(status) => status,
                None => {
                    return Ok(rejected_control(
                        "Muse native observation is unresolved; turn/start was not dispatched. Restart the Agent on the same worktree to continue.",
                    ));
                }
            },
        };
        if let Some(reason) = active_model_mismatch(&event_status) {
            return Ok(rejected_control(reason));
        }
        // k167b: a readback-settled terminal keeps the send gate until the
        // owned session proves idle with a fresh `session/read`, even when
        // the actor readback itself succeeded.
        if event_status.needs_idle_proof {
            match Self::reprove_idle_send_gate(session, proof_deadline).await {
                Some(fresh)
                    if !fresh.needs_idle_proof
                        && fresh.failure.is_none()
                        && !fresh.view_unavailable =>
                {
                    event_status = fresh;
                }
                _ => {
                    return Ok(rejected_control(
                        "Muse native observation is unresolved after a terminal; turn/start was not dispatched. Restart the Agent on the same worktree to continue.",
                    ));
                }
            }
        }
        if let Some(reason) = event_status.failure.clone() {
            if !crate::events::is_view_related_failure(&reason) {
                return Ok(rejected_control(&format!(
                    "{reason}; turn/start was not dispatched. Restart the Agent on the same worktree to continue when the source stays unresolved."
                )));
            }
            match Self::reprove_idle_send_gate(session, proof_deadline).await {
                Some(fresh)
                    if fresh.failure.is_none()
                        && !fresh.view_unavailable
                        && !fresh.needs_idle_proof =>
                {
                    event_status = fresh;
                }
                _ => {
                    return Ok(rejected_control(&format!(
                        "{reason}; turn/start was not dispatched. Restart the Agent on the same worktree to continue when the source stays unresolved."
                    )));
                }
            }
        }
        if event_status.active_command_id.is_some()
            && Self::reprove_idle_send_gate(session, proof_deadline)
                .await
                .is_none()
        {
            return Ok(rejected_control(
                "Muse could not prove the native session idle; turn/start was not dispatched.",
            ));
        }
        // Never dispatch once the rejection reserve is spent: without room
        // to return the outcome the caller settles `unknown` past a
        // dispatch it cannot observe.
        if Instant::now() >= proof_deadline {
            return Ok(rejected_control(
                "Muse send budget elapsed before turn/start; turn/start was not dispatched. Retry the send.",
            ));
        }
        let send_text = match &session.skill_pointer {
            Some(pointer) => format!("{pointer}\n\n{text}"),
            None => text.to_owned(),
        };
        let combined = with_claimed_context(&send_text, &params.context, "Muse")?;
        let command_id = params.command_id.clone();
        // Mint the caller-selected idempotency handle before the write: for a
        // fresh turn this derives the turn id, and the ack authoritatively
        // confirms it. A lost reply leaves the outcome unknown; the input is
        // never written a second time under another id.
        let (native_command_id, corrections, correction_texts, input_scope) = match task_send {
            Some(send) => (
                send.input.native_command_id.clone(),
                send.input.corrections.clone(),
                send.correction_texts,
                Some(send.input.scope.clone()),
            ),
            None => (new_command_id(), None, Vec::new(), None),
        };
        // A retained `configure` effort overlay rides the per-turn field
        // the installed schema accepts; without one the frozen session
        // value applies unchanged. The retained selector is the expected
        // provider model, including after Store settles an ambiguous
        // configure through exact native readback.
        let expected_model = params
            .model_override
            .clone()
            .or_else(|| session.expected_model.clone());
        if let Some(model) = expected_model.as_deref()
            && let Err(error) = check_model_mode(session, model, proof_deadline).await
        {
            return Ok(rejected_control(&error.message));
        }
        if let Some(model) = expected_model.as_deref()
            && session.expected_model.as_deref() != Some(model)
        {
            // Store can resolve a configure through readback after the
            // setter's reply was lost. Refresh our session selector from
            // that same native evidence before admitting another input.
            let selected = read_owned_session_value(
                &session.native_client,
                session.session_id.as_deref().unwrap_or_default(),
                proof_deadline,
            )
            .await;
            if selected
                .as_ref()
                .ok()
                .and_then(|session| session.pointer("/session/modelId"))
                .and_then(Value::as_str)
                != Some(model)
            {
                return Ok(rejected_control(
                    "Muse session/read did not confirm the accepted model for this input",
                ));
            }
            if session
                .events
                .remember_expected_model(model.to_owned())
                .await
                .is_err()
            {
                return Ok(rejected_control(
                    "Muse could not record the confirmed model before turn/start",
                ));
            }
            session.expected_model = Some(model.to_owned());
        }
        let effort = params
            .effort_override
            .clone()
            .or_else(|| session.selected_effort.clone());
        // What the native turn request actually carries, reported through
        // the turn association only under a `configure` overlay; plain
        // sends keep their exact event shape.
        let sent_effort = params
            .config_revision
            .is_some()
            .then(|| effort.clone())
            .flatten();
        let turn_params = Self::turn_start_params(
            native_command_id.clone(),
            session.session_id.clone().ok_or_else(|| {
                Error::new(ErrorCode::Unknown, "Muse session identity is unresolved")
            })?,
            std::iter::once(combined)
                .chain(correction_texts)
                .map(|text| NativeTurnInputPart {
                    part_type: "text".to_owned(),
                    text: Some(text),
                })
                .collect(),
            effort.clone(),
        );
        let encoded = serde_json::to_value(turn_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse turn/start params could not be encoded",
            )
        })?;
        if session
            .events
            .expect_turn_start(command_id.clone(), native_command_id.clone())
            .await
            .is_err()
        {
            return Ok(rejected_control(
                "Muse turn/start was not dispatched because its exact event binding could not be fenced",
            ));
        }
        // Keep a small part of the original budget for exact readback if the
        // native acknowledgement is lost.
        let response = session
            .native_client
            .call(
                "turn/start",
                encoded,
                deadline - std::time::Duration::from_secs(3),
            )
            .await;
        let response = match response {
            Ok(value) => value,
            Err(error) if native_no_write(error.code.as_str()) => {
                let _ = session
                    .events
                    .reject_turn_start(native_command_id.clone())
                    .await;
                return Ok(rejected_control("Muse turn/start was not dispatched"));
            }
            Err(error) if error.code == ErrorCode::NativeRejected => {
                let _ = session
                    .events
                    .reject_turn_start(native_command_id.clone())
                    .await;
                return Ok(rejected_control("Muse rejected turn/start"));
            }
            Err(error) if error.code == ErrorCode::FrameTooLarge => {
                let _ = session
                    .events
                    .reject_turn_start(native_command_id.clone())
                    .await;
                return Ok(rejected_control(
                    "Muse turn/start frame exceeded the native transport bound before dispatch",
                ));
            }
            Err(error) => {
                let observed = match session.session_id.as_deref() {
                    Some(session_id) => {
                        read_start_by_command(
                            &session.native_client,
                            session_id,
                            &native_command_id,
                            deadline,
                        )
                        .await
                    }
                    None => None,
                };
                if let Some(turn) = observed {
                    return Self::associate_sent_turn(
                        session,
                        SendAssociation {
                            command_id,
                            native_command_id,
                            turn_id: turn,
                            context: params.context,
                            effort: sent_effort,
                            corrections,
                            input_scope,
                        },
                        false,
                        params.config_revision,
                        effort,
                    )
                    .await;
                }
                let _ = session
                    .events
                    .unknown_turn_start(native_command_id.clone())
                    .await;
                session.phase = SessionPhase::Unknown;
                return Err(contextual_error(
                    error,
                    ErrorCode::Unknown,
                    "Muse turn/start may have applied; exact readback could not prove it and the input will not be repeated",
                ));
            }
        };
        // The ack is authoritative: take the turn id from it, verify it echoes
        // the exact submitted command, and accept only a started or queued
        // disposition.
        let started: NativeTurnStartResult =
            match serde_json::from_value::<NativeTurnStartResult>(response) {
                Ok(started)
                    if started.command_id == native_command_id
                        && !started.turn_id.trim().is_empty()
                        && matches!(started.disposition.as_str(), "started" | "queued")
                        && started.status == "accepted" =>
                {
                    started
                }
                Ok(steered)
                    if steered.command_id == native_command_id
                        && steered.disposition.as_str() == "steered" =>
                {
                    // A steered disposition means this input joined a live turn
                    // it did not create. PR1 holds single-flight and cannot
                    // associate that input exactly, so the command and the
                    // session latch unknown; the input is never resubmitted.
                    let _ = session
                        .events
                        .unknown_turn_start(native_command_id.clone())
                        .await;
                    session.phase = SessionPhase::Unknown;
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Muse turn/start steered the input into a turn it did not create",
                    ));
                }
                _ => {
                    let _ = session
                        .events
                        .unknown_turn_start(native_command_id.clone())
                        .await;
                    session.phase = SessionPhase::Unknown;
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Muse turn/start returned no exact turn identity",
                    ));
                }
            };
        Self::associate_sent_turn(
            session,
            SendAssociation {
                command_id,
                native_command_id,
                turn_id: started.turn_id,
                context: params.context,
                effort: sent_effort,
                corrections,
                input_scope,
            },
            started.disposition == "queued",
            params.config_revision,
            effort,
        )
        .await
    }

    async fn associate_sent_turn(
        session: &mut AgentSession,
        send: SendAssociation,
        native_queued: bool,
        config_revision: Option<i64>,
        effort: Option<String>,
    ) -> Result<Value> {
        let native_command_id = send.native_command_id.clone();
        let turn_id = send.turn_id.clone();
        session.current_turn = Some((send.command_id.clone(), turn_id.clone()));
        let associated = match session.events.associate_turn(send, native_queued).await {
            Ok(associated) => associated,
            Err(_) => {
                let _ = session.events.unknown_turn_start(native_command_id).await;
                session.phase = SessionPhase::Unknown;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Muse turn was accepted but its exact turn association was not retained",
                ));
            }
        };
        // The first turn carrying the skill text is now accepted and
        // acknowledged: later turns send plain input.
        session.skill_pointer = None;
        // Echo what the native request carried when a `configure` overlay
        // applied, so the settled outcome reads back the effective values
        // alongside the native turn association. Unchanged without one.
        let state = if associated { "applied" } else { "queued" };
        let mut result = json!({"state": state, "turn_id": turn_id});
        if let Some(revision) = config_revision {
            result["config_revision"] = json!(revision);
            result["effort"] = json!(effort);
        }
        Ok(result)
    }
}

fn active_model_mismatch(status: &EventStatus) -> Option<&str> {
    status
        .model_mismatch
        .as_ref()
        .filter(|(turn, _)| status.active_turn_id.as_deref() == Some(turn))
        .map(|(_, reason)| reason.as_str())
}

/// Fresh exact idle proof for the send gate (k167b): one raw
/// `session/read`, checked with #427's exact rule (exact session, status
/// `idle`, explicitly null `activeTurnId`, healthy history). Any failure —
/// transport, schema, or unproven state — is not idle: the caller rejects
/// instead of dispatching.
pub(super) async fn session_read_proves_owned_idle(
    client: &NativeClient,
    session_id: &str,
    deadline: Instant,
) -> bool {
    if Instant::now() >= deadline {
        return false;
    }
    match read_owned_session_value(client, session_id, deadline).await {
        Ok(value) => crate::events::session_read_proves_idle(&value, session_id),
        Err(_) => false,
    }
}

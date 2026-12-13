use super::*;
use crate::events::{EventStatus, InputBinding, SendAssociation};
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
        task_send: Option<eliot_core::TaskAttemptInitialSendParams>,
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
        let observed = session
            .events
            .view_readback_at(session_id.clone(), None, proof_deadline)
            .await;
        if let Ok(status) = &observed {
            if let Some(reason) = active_model_mismatch(status) {
                return Ok(rejected_control(reason));
            }
            if let Some(reason) = status.failure.as_deref()
                && !crate::events::is_view_related_failure(reason)
            {
                return Ok(rejected_control(&format!(
                    "{reason}; turn/start was not dispatched"
                )));
            }
        }
        // At most one bounded idle proof for a stale view or terminal latch.
        let status = match observed {
            Ok(status)
                if !status.needs_idle_proof
                    && status.failure.is_none()
                    && status.active_command_id.is_none() =>
            {
                status
            }
            _ => match Self::reprove_idle_send_gate(session, proof_deadline).await {
                Some(status)
                    if status.failure.is_none()
                        && !status.view_unavailable
                        && !status.needs_idle_proof
                        && status.active_command_id.is_none() =>
                {
                    status
                }
                _ => {
                    return Ok(rejected_control(
                        "Muse could not prove the native session idle; turn/start was not dispatched.",
                    ));
                }
            },
        };
        if status.send_queued {
            return Ok(rejected_control(
                "Muse is still awaiting the previous native turn start",
            ));
        }
        if status
            .input
            .as_ref()
            .is_some_and(|input| input.turn_id.is_some())
        {
            session.skill_pointer = None;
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
        let native_command_id = new_command_id();
        let (corrections, correction_texts, input_scope, previous_turn_id) = match task_send {
            Some(input) => (
                input.corrections,
                input.correction_texts,
                Some(input.scope),
                input.previous_turn_id,
            ),
            None => (None, Vec::new(), None, None),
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
            if let Err(error) = session
                .confirm_idle_model(&session_id, model, proof_deadline)
                .await
            {
                return Ok(rejected_control(&error.message));
            }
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
            session_id.clone(),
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
            .expect_turn_start(SendAssociation {
                binding: InputBinding {
                    command_id,
                    native_command_id: native_command_id.clone(),
                    input_scope,
                    previous_turn_id,
                    turn_id: None,
                },
                context: params.context,
                effort: sent_effort,
                corrections,
            })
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
        let (turn_id, queued) = match response {
            Err(error)
                if native_no_write(error.code.as_str())
                    || error.code == ErrorCode::NativeRejected =>
            {
                session.events.reject_turn_start(native_command_id).await?;
                return Ok(rejected_control(&format!(
                    "Muse turn/start was not dispatched ({})",
                    error.code
                )));
            }
            Ok(value) => match serde_json::from_value::<NativeTurnStartResult>(value) {
                Ok(started)
                    if started.command_id == native_command_id
                        && !started.turn_id.trim().is_empty()
                        && matches!(started.disposition.as_str(), "started" | "queued")
                        && started.status == "accepted" =>
                {
                    (Some(started.turn_id), started.disposition == "queued")
                }
                _ => {
                    // An ambiguous disposition (including steer) cannot bind a new turn.
                    let _ = session.events.unknown_turn_start(native_command_id).await;
                    session.phase = SessionPhase::Unknown;
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Muse turn/start returned no exact new turn identity",
                    ));
                }
            },
            Err(_) => {
                let turn = read_start_by_command(
                    &session.native_client,
                    &session_id,
                    &native_command_id,
                    deadline,
                )
                .await;
                (turn, false)
            }
        };
        // A lost ACK leaves the original association in the event actor.
        // A later exact turn/started or bounded view read uses the same intake.
        let associated = match session
            .events
            .associate_turn(native_command_id, turn_id.clone(), queued)
            .await
        {
            Ok(turn) => turn,
            Err(error) => {
                session.phase = SessionPhase::Unknown;
                return Err(contextual_error(
                    error,
                    ErrorCode::Unknown,
                    "Muse native turn association was not retained",
                ));
            }
        };
        let state = if associated.is_some() {
            "applied"
        } else {
            "queued"
        };
        let Some(turn_id) = associated.or(turn_id) else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse turn/start awaits exact native evidence and will not be repeated",
            ));
        };
        session.skill_pointer = None;
        let mut result = json!({"state":state, "turn_id":turn_id});
        if let Some(revision) = params.config_revision {
            result["config_revision"] = json!(revision);
            result["effort"] = json!(effort);
        }
        Ok(result)
    }
}

impl AgentSession {
    pub(super) async fn read_input(
        &self,
        input: &InputBinding,
        deadline: Instant,
    ) -> Result<Option<String>> {
        if input.turn_id.is_some() {
            return Ok(input.turn_id.clone());
        }
        let Some(session_id) = self.session_id.as_deref() else {
            return Ok(None);
        };
        let Some(turn) = read_start_by_command(
            &self.native_client,
            session_id,
            &input.native_command_id,
            deadline,
        )
        .await
        else {
            return Ok(None);
        };
        self.events
            .associate_turn(input.native_command_id.clone(), Some(turn), false)
            .await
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

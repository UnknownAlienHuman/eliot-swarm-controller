use super::*;
use crate::events::ManualCompactionOutcome;
use crate::native::types::{
    NativeModelListParams, NativeModelListResult, NativeSessionCompactParams,
    NativeSessionCompactResult, NativeSessionSetModelParams, NativeSessionSetModelResult,
    NativeSettingsReadResult, NativeTurnCancelParams, NativeTurnCancelResult,
    is_reasoning_effort_tier,
};
use eliot_plugin::session::{ModelSelection, request_reply_ids};

// Leave time to return the terminal result within the daemon's 180 s compact RPC.
const COMPACTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(175);

impl MusePlugin {
    pub(super) async fn command(&mut self, raw: &Value, deadline: Instant) -> Result<Value> {
        let params: AgentCommandParams = decode(raw, "Muse agent.command params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Muse",
        )?;
        match &params.verb {
            AgentCommandVerb::Send => self.send_command(params, None, deadline).await,
            AgentCommandVerb::Configure => self.configure_command(params).await,
            AgentCommandVerb::Compact => self.compact_command(params, deadline).await,
            AgentCommandVerb::Steer => self.steer_command(params).await,
            AgentCommandVerb::Inject => self.inject_active_turn(params).await,
            AgentCommandVerb::Interrupt => self.interrupt_command(params).await,
            AgentCommandVerb::Approve | AgentCommandVerb::Deny | AgentCommandVerb::Answer => {
                self.reply_request(params).await
            }
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Muse plugin command verb is not implemented",
            )),
        }
    }

    async fn compact_command(
        &self,
        params: AgentCommandParams,
        deadline: Instant,
    ) -> Result<Value> {
        if params.turn_id.is_some() || params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "compact requires an idle session binding",
            ));
        }
        let session = self
            .session
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Muse Agent session has not started"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        let status = session.events.status();
        if session.phase != SessionPhase::Ready
            || !status.ready
            || status.active_command_id.is_some()
            || status.active_turn_id.is_some()
            || status.send_queued
            || status.source_unknown
            || status.needs_idle_proof
        {
            return Ok(rejected_control(
                "Muse compact requires a confirmed idle session",
            ));
        }
        let (Some(session_id), Some(turn)) =
            (session.session_id.as_deref(), status.last_turn.as_ref())
        else {
            return Ok(rejected_control(
                "Muse compact requires a completed native turn",
            ));
        };
        let native_command_id = new_command_id();
        let encoded = serde_json::to_value(NativeSessionCompactParams {
            command_id: &native_command_id,
            session_id,
            turn_id: &turn.turn_id,
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse session/compact params could not be encoded",
            )
        })?;
        let terminal_deadline = Instant::now() + COMPACTION_TIMEOUT;
        let value = match session
            .native_client
            .call("session/compact", encoded, deadline)
            .await
        {
            Ok(value) => value,
            Err(error)
                if native_no_write(error.code.as_str())
                    || error.code == ErrorCode::NativeRejected =>
            {
                return Ok(rejected_control(&error.message));
            }
            Err(error) => return Err(error),
        };
        let ack: NativeSessionCompactResult = serde_json::from_value(value).map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Muse session/compact response was invalid",
            )
        })?;
        match (ack.command_id == native_command_id, ack.status.as_str()) {
            (true, "accepted") => {}
            (true, "noop") => return Ok(rejected_control("Muse reported no compactable history")),
            _ => {
                return Ok(unknown_control(
                    "Muse session/compact admission was not confirmed",
                ));
            }
        }
        // The idle command lane admits one compact. MSP binds its terminal item
        // to the owning turn and manual trigger, with an item ID independent of the ACK.
        let Some(fact) = session
            .events
            .wait_manual_compaction(
                &turn.turn_id,
                status.last_manual_compaction.as_ref(),
                terminal_deadline,
            )
            .await
        else {
            return Ok(unknown_control(
                "Muse did not report the exact compaction outcome",
            ));
        };
        match fact.outcome {
            ManualCompactionOutcome::Compacted => Ok(json!({
                "state": "applied",
                "command_id": params.command_id,
                "compaction": {"completed": true, "receipt_id": fact.receipt_id},
            })),
            ManualCompactionOutcome::Noop => Ok(rejected_control("Muse reported no compaction")),
            outcome => Ok(json!({
                "state": "failed",
                "reason": match outcome {
                    ManualCompactionOutcome::Cancelled => "Muse cancelled compaction",
                    _ => "Muse reported compaction failure",
                },
            })),
        }
    }

    /// Switch the live session model through `session/setModel` (and the
    /// standing reasoning effort through `session/setReasoningEffort` when
    /// requested), between turns only. The switch runs only when no turn
    /// is active, so a mid-turn configure refuses before any write with
    /// proof of no effect. Each setter ack is verified
    /// against its readback (`session/read` for the model, the durable
    /// `session/reasoningEffortChanged` view event for the effort); a
    /// refusal or a provably-undispatched write refuses with its reason,
    /// and a lost or ambiguous outcome keeps the original operation
    /// available for exact readback without replaying the setter.
    async fn configure_command(&mut self, params: AgentCommandParams) -> Result<Value> {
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
        let session_id = session
            .session_id
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::Unknown, "Muse session identity is unresolved"))?;
        let requested = match parse_configure_request(&params.args) {
            Ok(request) => request,
            Err(error) => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": error.message,
                }));
            }
        };
        let Some(requested_model) = requested.model else {
            return Ok(json!({
                "state": "rejected",
                "reason": "Muse configure needs a model; an effort-only change applies per turn without a native switch",
            }));
        };
        // Busy gate before any native write: an exact active turn means a
        // model call is in flight. The native would admit the selection
        // for the next model-call boundary; Eliot refuses instead so the
        // outcome stays exact.
        let event_status = match session.events.view_readback(session_id.clone(), None).await {
            Ok(status) => status,
            Err(_) => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Muse native observation is unresolved; session/setModel was not dispatched",
                }));
            }
        };
        if let Some(reason) = event_status.failure {
            return Ok(json!({
                "state": "rejected",
                "reason": format!("{reason}; session/setModel was not dispatched"),
            }));
        }
        if event_status.active_turn_id.is_some() {
            return Ok(json!({
                "state": "rejected",
                "reason": "Muse already has an active turn; configure the model between turns",
            }));
        }
        if event_status.send_queued {
            return Ok(json!({
                "state": "rejected",
                "reason": "Muse has a send queued for its next turn; configure the model between turns",
            }));
        }
        let deadline = Instant::now() + RPC_TIMEOUT;
        if let Err(error) = check_model_mode(session, &requested_model, deadline).await {
            return Ok(rejected_control(&error.message));
        }
        // The exact catalogue row supplies effort variants when available.
        let catalog: NativeModelListResult = match session
            .native_client
            .call(
                "model/list",
                serde_json::to_value(NativeModelListParams {
                    session_id: Some(session_id.clone()),
                })
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Muse model/list params could not be encoded",
                    )
                })?,
                deadline,
            )
            .await
        {
            Ok(response) => match serde_json::from_value(response) {
                Ok(catalog) => catalog,
                Err(_) => {
                    return Ok(json!({
                        "state": "rejected",
                        "reason": "Muse model/list result did not match the installed schema; session/setModel was not dispatched",
                    }));
                }
            },
            Err(_) => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Muse configure catalogue readback failed; session/setModel was not dispatched",
                }));
            }
        };
        let selection = ModelSelection::new(
            &requested_model,
            catalog
                .models
                .iter()
                .find(|model| model.model_id == requested_model),
        );
        if let Some(effort) = requested.effort.as_deref()
            && !is_contributor_model(selection.id)
            && !selection.allows_effort(|entry| match entry.variants.as_ref() {
                Some(NativeModelEffortVariants::Known(variants)) => {
                    variants.iter().any(|variant| variant == effort)
                }
                _ => true,
            })
        {
            return Ok(json!({
                "state": "rejected",
                "reason": format!("Muse effort {effort} is not a variant of model {requested_model}"),
            }));
        }
        let model_command = new_command_id();
        let model_params = serde_json::to_value(NativeSessionSetModelParams {
            command_id: model_command.clone(),
            session_id: session_id.clone(),
            model: catalog.selection(selection.id),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse session/setModel params could not be encoded",
            )
        })?;
        // The retained Runtime must recognize this operation even if
        // the native acknowledgement never reaches this client.
        let previous_operation = session.configure_operation_id.replace(params.command_id);
        let model_response = match session
            .native_client
            .call("session/setModel", model_params, deadline)
            .await
        {
            Ok(value) => value,
            Err(error) if error.code == ErrorCode::NativeRejected => {
                session.configure_operation_id = previous_operation;
                return Ok(with_model_catalogue_diagnostic(
                    json!({
                        "state": "rejected",
                        "reason": error.message,
                        "origin": FailureOrigin::Harness,
                        "origin_evidence": "Muse session/setModel returned a native error",
                        "where": "plugin.muse.configure.set_model",
                    }),
                    selection.catalogue_omits_model(),
                ));
            }
            Err(error) if native_no_write(error.code.as_str()) => {
                session.configure_operation_id = previous_operation;
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Muse session/setModel was not dispatched",
                }));
            }
            Err(error) => {
                return Err(contextual_error(
                    error,
                    ErrorCode::Unknown,
                    "Muse session/setModel may have changed native state; it will not be repeated",
                ));
            }
        };
        check_configure_model_ack(model_response, &model_command)?;
        // Verify the switch against the owned session before reporting it:
        // the ack admits the selection for subsequent model calls, and the
        // readback proves which model the session now carries.
        let reread = read_owned_session(&session.native_client, &session_id)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "Muse session/read did not prove the model switch ({})",
                        error.message
                    ),
                )
            })?;
        if reread.session.model_id.as_deref() != Some(requested_model.as_str()) {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("Muse session/read did not prove the model switch to {requested_model}"),
            ));
        }
        if reread.session.status != "idle" || reread.session.active_turn_id.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse session/read did not prove the owned session is idle after configure",
            ));
        }
        session.expected_model = Some(requested_model.clone());
        session
            .events
            .remember_expected_model(requested_model.clone())
            .await?;
        Ok(with_model_catalogue_diagnostic(
            json!({
                "state": "applied",
                "accepted_model": requested_model,
                "model_verified": false,
            }),
            selection.catalogue_omits_model(),
        ))
    }

    pub(super) async fn interrupt_command(&mut self, params: AgentCommandParams) -> Result<Value> {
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
        let turn_id = params.turn_id.as_deref().filter(|id| !id.is_empty());
        if params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "turn/cancel does not accept request_id",
            ));
        }
        if session.phase == SessionPhase::Stopped {
            return Err(Error::new(
                ErrorCode::BadState,
                "Muse plugin is stopping; no further input is accepted",
            ));
        }
        let event_status = session.events.status();
        if !params.owner_control
            && (session.phase != SessionPhase::Ready || event_status.source_unknown)
        {
            let reason = if event_status.view_unavailable {
                format!(
                    "Muse interrupt refused: native view unavailable ({}); the recorded source gap leaves the turn outcome unknown",
                    event_status
                        .view_unavailable_reason
                        .unwrap_or(crate::native::types::NativeHistoryNoneReason::Other)
                        .label(),
                )
            } else {
                "Muse interrupt does not match a healthy active turn".to_owned()
            };
            let result = rejected_control(&reason);
            return Ok(result);
        }
        let Some(turn_id) = turn_id else {
            return eliot_plugin::session::idle_interrupt_result(
                &params.command_id,
                params.owner_control
                    && event_status.ready
                    && !event_status.stopped
                    && event_status.active_turn_id.is_none()
                    && event_status.active_command_id.is_none()
                    && !event_status.send_queued
                    && !event_status.source_unknown
                    && !event_status.batch_unknown
                    && !event_status.needs_idle_proof
                    && !event_status.view_unavailable
                    && event_status.failure.is_none(),
            );
        };
        // The turn itself is gated authoritatively: the event task owns the
        // active turn and answers behind the terminal commit, so an interrupt
        // that arrives after the terminal batch sees `stale_turn` instead of
        // sending a second native cancel.
        if !params.owner_control {
            match session.events.check_turn(turn_id).await {
                Ok(true) => {}
                Ok(false) => {
                    return Ok(rejected_control(
                        "Muse turn/cancel does not match the exact active turn",
                    ));
                }
                Err(error) => return Ok(unknown_control(&error.message)),
            }
        }
        let Some(native_session) = session.session_id.clone() else {
            let result = unknown_control("Muse session identity is unresolved");
            return Ok(result);
        };
        // Name the captured turn when known: halt running,
        // keep queue — queued submits are a different object (`turn/unqueue`)
        // and are never touched here. Admission is not the stop: the turn
        // ends when its `turn/completed` with terminal `cancelled` folds on
        // the stream.
        let native_command_id = new_command_id();
        let cancel_params = NativeTurnCancelParams {
            command_id: native_command_id.clone(),
            session_id: native_session,
            turn_id: Some(turn_id.to_owned()),
        };
        let encoded = match serde_json::to_value(cancel_params) {
            Ok(encoded) => encoded,
            Err(_) => {
                let result = unknown_control("Muse turn/cancel params could not be encoded");
                return Ok(result);
            }
        };
        let response = session
            .native_client
            .call("turn/cancel", encoded, Instant::now() + RPC_TIMEOUT)
            .await;
        match response {
            Err(error)
                if native_no_write(error.code.as_str())
                    || error.code == ErrorCode::NativeRejected
                    || error.code == ErrorCode::FrameTooLarge =>
            {
                let result = rejected_control(&format!(
                    "Muse turn/cancel was not applied: {}",
                    error.message
                ));
                Ok(result)
            }
            Err(_) => {
                let result = unknown_control("Muse turn/cancel outcome is unknown");
                Ok(result)
            }
            Ok(value) => {
                let cancelled: NativeTurnCancelResult = match serde_json::from_value(value) {
                    Ok(cancelled) => cancelled,
                    Err(_) => {
                        let result = unknown_control("Muse turn/cancel response was invalid");
                        return Ok(result);
                    }
                };
                if cancelled.command_id != native_command_id
                    || cancelled.status != "accepted"
                    || cancelled.turn_id != turn_id
                {
                    let result = unknown_control("Muse turn/cancel did not stop its exact turn");
                    return Ok(result);
                }
                let result = json!({
                    "state": "applied",
                    "command_id": params.command_id,
                    "turn_id": params.turn_id,
                });
                Ok(result)
            }
        }
    }

    async fn reply_request(&mut self, params: AgentCommandParams) -> Result<Value> {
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
        let (turn_id, request_id) = request_reply_ids(&params, "Muse")?;
        match session
            .events
            .reply_request(
                params.command_id.clone(),
                request_id.to_owned(),
                turn_id.to_owned(),
                params.verb.as_str().to_owned(),
                params.args.clone(),
            )
            .await
        {
            Ok(result) => Ok(result),
            Err(error) if native_no_write(error.code.as_str()) => {
                let result = rejected_control("Muse request reply was not dispatched");
                Ok(result)
            }
            Err(error) if error.code == ErrorCode::Unknown => {
                Ok(unknown_control("Muse request reply outcome is unknown"))
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "invalid" | "unsupported" | "secret_in_payload" | "stale_turn" | "not_found"
                ) =>
            {
                let result = rejected_control(&error.message);
                Ok(result)
            }
            Err(error) => Err(error),
        }
    }
}

/// A `configure` model and/or effort request. Admission already gated the
/// fields against `ConfigureSupport`; this re-checks shape so a malformed
/// dispatch refuses before any native write.
fn parse_configure_request(args: &Value) -> Result<eliot_core::ConfigureCommandArgs> {
    let model = args
        .get("model")
        .and_then(Value::as_str)
        .filter(|model| !model.trim().is_empty())
        .map(str::to_owned);
    let effort = args
        .get("effort")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if let Some(effort) = effort.as_deref()
        && !is_reasoning_effort_tier(effort)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("Muse effort {effort} is not a supported reasoning tier"),
        ));
    }
    if model.is_none() && effort.is_none() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Muse configure needs a model or an effort",
        ));
    }
    Ok(eliot_core::ConfigureCommandArgs { model, effort })
}

fn check_configure_model_ack(response: Value, command_id: &str) -> Result<()> {
    let ack: NativeSessionSetModelResult = serde_json::from_value(response).map_err(|_| {
        Error::new(
            ErrorCode::Unknown,
            "Muse session/setModel ack did not match the installed schema",
        )
    })?;
    if ack.command_id != command_id || ack.status != "accepted" {
        return Err(Error::new(
            ErrorCode::Unknown,
            "Muse session/setModel did not acknowledge the exact submitted command",
        ));
    }
    Ok(())
}

pub(super) async fn check_model_mode(
    session: &AgentSession,
    model: &str,
    deadline: Instant,
) -> Result<()> {
    let contributor = is_contributor_model(model);
    if session.contributor_mode_forced {
        return if contributor {
            Ok(())
        } else {
            Err(Error::new(
                ErrorCode::Unsupported,
                "Muse Contributor mode is fixed on for this host. Start a new Muse Agent with an ordinary model to use that selector.",
            ))
        };
    }
    if !contributor {
        return Ok(());
    }
    // A host started without an override can use the Owner's native
    // Contributor mode. MSP's settings writes would persist native settings.
    let response = session
        .native_client
        .call("settings/read", json!({}), deadline)
        .await;
    if response
        .ok()
        .and_then(|value| serde_json::from_value::<NativeSettingsReadResult>(value).ok())
        .is_some_and(|settings| settings.values.contributor_mode_enabled)
    {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::Unsupported,
        "Muse Contributor mode is unconfirmed for this host. Enable it in Muse or start a new Agent with a Contributor profile.",
    ))
}

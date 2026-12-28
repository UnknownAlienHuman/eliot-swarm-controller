use super::*;
use crate::native::native_error_code;
use crate::native::types::{NativeTurnSteerParams, NativeTurnSteerResult};
use eliot_core::{ContextOutcome, InjectArgs};

const STEER_READ_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// A failed read is safe to refuse before input dispatch. It is never a
/// terminal verdict, and never permission to change or replay the input.
fn validate_steer_readback(readback: Result<Value>, session_id: &str, turn_id: &str) -> Result<()> {
    let refusal = || {
        Error::new(
            ErrorCode::NativeRejected,
            "Muse steer refused before dispatch: session/read did not prove a readable native log and the exact running turn; no turn/steer was sent",
        )
    };
    let value = readback.map_err(|_| refusal())?;
    let read: NativeSessionReadResult = serde_json::from_value(value).map_err(|_| refusal())?;
    if read.session.session_id != session_id
        || read.session.status != "running"
        || read.session.active_turn_id.as_deref() != Some(turn_id)
        || read.view_cursor.trim().is_empty()
        || read.history.unavailable_reason().is_some()
    {
        return Err(refusal());
    }
    Ok(())
}

/// Verdict of the post-steer absorption readback.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SteerAbsorption {
    Absorbed,
    NoExactMatch,
    Unreadable,
}

/// Settle wait before the absorption readback: native commits the steered
/// item asynchronously after the turn/steer ack (observed under concurrent
/// steers on 1.4.25), so an immediate read can miss a landed input.
const STEER_READBACK_SETTLE: std::time::Duration = std::time::Duration::from_millis(750);

/// A token-like native string (enum or opaque id) is safe to persist
/// verbatim; anything else is content-shaped and persists as its length.
fn steer_token(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

fn truncate_str(text: &str, max: usize) -> String {
    if text.len() <= max {
        text.to_owned()
    } else {
        text.chars().take(max).collect()
    }
}

/// Redacted shape of a turn/steer result for the command outcome: ids become
/// echo booleans, the admission status stays verbatim when token-like.
/// Bounded and content-free.
fn steer_result_shape(value: &Value, command_id: &str, turn_id: &str) -> Value {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or_default();
    json!({
        "status": if steer_token(status) {
            Value::String(status.to_owned())
        } else {
            json!({"non_token_len": status.len()})
        },
        "command_echo": value.get("commandId").and_then(Value::as_str) == Some(command_id),
        "turn_echo": value.get("turnId").and_then(Value::as_str) == Some(turn_id),
    })
}

/// Redacted shape of a turn/steer transport outcome: mapped code, location,
/// origin and bounded evidence. The native message itself is never persisted.
fn steer_error_shape(error: &Error) -> Value {
    json!({
        "error_code": error.code.as_str(),
        "where": error.failure_where.as_deref().unwrap_or_default(),
        "origin": format!("{:?}", error.origin_or_unknown()),
        "origin_evidence": truncate_str(
            error.origin_evidence.as_deref().unwrap_or_default(),
            160,
        ),
        "native_code": native_error_code(error),
    })
}

/// Match the submitted command to a turn item or a queue entry by native ID.
/// A snapshot without a match cannot prove that Muse refused the input.
fn steer_readback_verdict(read: &Value, command_id: &str) -> SteerAbsorption {
    let items = read
        .get("history")
        .filter(|history| history.get("mode").and_then(Value::as_str) == Some("inline"))
        .and_then(|history| history.get("items"))
        .and_then(Value::as_array);
    if let Some(items) = items
        && items
            .iter()
            .any(|item| item.get("commandId").and_then(Value::as_str) == Some(command_id))
    {
        return SteerAbsorption::Absorbed;
    }
    let queued_inputs = read.get("queuedInputs");
    let queued_entries = queued_inputs.and_then(Value::as_array);
    if queued_entries.is_some_and(|entries| {
        entries
            .iter()
            .any(|entry| entry["sourceCommandId"].as_str() == Some(command_id))
    }) {
        return SteerAbsorption::Absorbed;
    }
    if items.is_none() || (queued_inputs.is_some() && queued_entries.is_none()) {
        return SteerAbsorption::Unreadable;
    }
    SteerAbsorption::NoExactMatch
}

/// Read back whether one steered input reached the native log: one bounded
/// item read after a short settle wait. Read-only; never retries the input.
async fn steer_absorption_readback(
    client: &NativeClient,
    session_id: &str,
    command_id: &str,
) -> SteerAbsorption {
    eliot_plugin::retry::wait_until(Some(Instant::now() + STEER_READBACK_SETTLE)).await;
    let params = match serde_json::to_value(NativeSessionReadParams {
        session_id: session_id.to_owned(),
        exclude_items: Some(false),
    }) {
        Ok(params) => params,
        Err(_) => return SteerAbsorption::Unreadable,
    };
    match client
        .call("session/read", params, Instant::now() + STEER_READ_DEADLINE)
        .await
    {
        Ok(read) => steer_readback_verdict(&read, command_id),
        Err(_) => SteerAbsorption::Unreadable,
    }
}

/// Stamp one steer result with its evidence: whether the input provably
/// reached the native log (`absorbed`; null means unresolved), the bounded
/// native shape, and the readback verdict when one ran.
fn attach_steer_settlement(
    result: &mut Value,
    absorbed: Option<bool>,
    shape: Value,
    readback: Option<SteerAbsorption>,
) {
    result["absorbed"] = absorbed.map_or(Value::Null, Value::Bool);
    result["native_steer"] = shape;
    if let Some(verdict) = readback {
        result["readback"] = Value::String(
            match verdict {
                SteerAbsorption::Absorbed => "absorbed",
                SteerAbsorption::NoExactMatch => "absent",
                SteerAbsorption::Unreadable => "unreadable",
            }
            .to_owned(),
        );
    }
}

/// A steer refused before dispatch: nothing was sent, so the input provably
/// did not reach the native log.
fn predispatched_steer_rejection(reason: &str, stage: &str) -> Value {
    let mut result = rejected_control(reason);
    attach_steer_settlement(
        &mut result,
        Some(false),
        json!({"dispatched": false, "stage": stage}),
        None,
    );
    result
}

/// An unknown reached before dispatch: nothing was sent; the shape records
/// where the command stopped.
fn undispatched_steer_unknown(reason: &str, stage: &str) -> Value {
    let mut result = unknown_control(reason);
    attach_steer_settlement(
        &mut result,
        Some(false),
        json!({"dispatched": false, "stage": stage}),
        None,
    );
    result
}

impl MusePlugin {
    pub(super) async fn steer_command(&mut self, params: AgentCommandParams) -> Result<Value> {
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
        if params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "turn/steer does not accept request_id",
            ));
        }
        let turn_id = params
            .turn_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleTurn,
                    "turn/steer requires a captured turn id",
                )
            })?;
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Muse steer requires args.text"))?;
        if params.verb != AgentCommandVerb::Inject && text.len() > MAX_TEXT_BYTES {
            return Ok(predispatched_steer_rejection(
                "Muse steer input exceeds 512 KiB",
                "oversize",
            ));
        }
        if session.secrets.iter().any(|secret| text.contains(secret)) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Muse steer contains a known credential",
            ));
        }
        if session.phase != SessionPhase::Ready || session.events.status().source_unknown {
            return Ok(predispatched_steer_rejection(
                "Muse steer refused before dispatch: native source is unavailable; no turn/steer was sent",
                "source",
            ));
        }
        let Some(native_session) = session.session_id.clone() else {
            return Ok(predispatched_steer_rejection(
                "Muse steer refused before dispatch: session identity is unresolved",
                "session",
            ));
        };
        // A healthy local turn binding cannot prove that Muse can still read
        // its origin log. Long-log origin failures can be admitted by steer
        // and then fail the native turn. Probe the read-only lane first; a
        // failed probe has no input effect and must never be sent as a steer.
        let readback = session
            .native_client
            .call(
                "session/read",
                serde_json::to_value(NativeSessionReadParams {
                    session_id: native_session.clone(),
                    exclude_items: Some(true),
                })
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Muse steer read params could not be encoded",
                    )
                })?,
                Instant::now() + STEER_READ_DEADLINE,
            )
            .await;
        if let Ok(value) = &readback
            && let Ok(read) = serde_json::from_value::<NativeSessionReadResult>(value.clone())
            && read.session.session_id == native_session
            && let Some(reason) = read.history.unavailable_reason()
        {
            let _ = session
                .events
                .view_readback(native_session.clone(), Some(reason))
                .await;
        }
        if let Err(error) = validate_steer_readback(readback, &native_session, turn_id) {
            return Ok(predispatched_steer_rejection(&error.message, "readback"));
        }
        // The turn itself is gated authoritatively: the event task owns the
        // active turn and answers behind the terminal commit, so a steer
        // that arrives after the terminal batch never writes to a dead turn.
        let native_command_id = new_command_id();
        let live = match session
            .events
            .check_turn(turn_id, Some(&native_command_id))
            .await
        {
            Ok(live) => live,
            Err(error) => {
                return Ok(undispatched_steer_unknown(&error.message, "turn_gate"));
            }
        };
        if let Some((_, reason)) = session.events.status().model_mismatch {
            return Ok(predispatched_steer_rejection(&reason, "model"));
        }
        if !live {
            return Ok(predispatched_steer_rejection(
                "Muse turn/steer does not match the exact active turn",
                "exact_turn",
            ));
        }
        if session.events.status().source_unknown {
            return Ok(predispatched_steer_rejection(
                "Muse steer refused before dispatch: native source became unavailable during readback",
                "source",
            ));
        }
        // `expectedTurnId` always carries the exact active turn: input meant
        // for turn A can never leak into turn B, and the ack must confirm the
        // same turn absorbed it.
        let steer_params = NativeTurnSteerParams {
            command_id: native_command_id.clone(),
            expected_turn_id: turn_id.to_owned(),
            input: vec![NativeTurnInputPart {
                part_type: "text".to_owned(),
                text: Some(text.to_owned()),
            }],
            session_id: native_session.clone(),
        };
        let encoded = match serde_json::to_value(steer_params) {
            Ok(encoded) => encoded,
            Err(_) => {
                return Ok(undispatched_steer_unknown(
                    "Muse turn/steer params could not be encoded",
                    "encode",
                ));
            }
        };
        let response = session
            .native_client
            .call("turn/steer", encoded, Instant::now() + RPC_TIMEOUT)
            .await;
        match response {
            Err(error)
                if native_no_write(error.code.as_str())
                    || error.code == ErrorCode::NativeRejected
                    || error.code == ErrorCode::FrameTooLarge =>
            {
                // Proven no effect: native refused admission (1.4.25 answers
                // a dead turn with commandRejected and lands nothing).
                let mut result = rejected_control("Muse turn/steer was not applied");
                attach_steer_settlement(&mut result, Some(false), steer_error_shape(&error), None);
                eliot_plugin::session::attach_failure_origin(
                    &mut result,
                    "muse",
                    error.origin_or_unknown(),
                    error
                        .origin_evidence
                        .as_deref()
                        .unwrap_or("native refusal lacks an origin signal"),
                    &eliot_core::SecretPolicy::new(session.secrets.iter()),
                );
                Ok(result)
            }
            Err(error) => {
                // Uncertain effect: a timeout, transport fault, or native
                // error that leaves admission unruled-out. Read back before
                // concluding; only a proven absorption settles applied.
                let shape = steer_error_shape(&error);
                let verdict = steer_absorption_readback(
                    &session.native_client,
                    &native_session,
                    &native_command_id,
                )
                .await;
                if verdict == SteerAbsorption::Absorbed {
                    let mut result = json!({
                        "state": "applied",
                        "command_id": params.command_id.clone(),
                        "turn_id": turn_id,
                    });
                    attach_steer_settlement(&mut result, Some(true), shape, Some(verdict));
                    return Ok(result);
                }
                let mut result = unknown_control("Muse turn/steer outcome is unknown");
                attach_steer_settlement(&mut result, None, shape, Some(verdict));
                Ok(result)
            }
            Ok(value) => {
                let shape = steer_result_shape(&value, &native_command_id, turn_id);
                let admitted = serde_json::from_value::<NativeTurnSteerResult>(value)
                    .ok()
                    .filter(|steered| {
                        steered.command_id == native_command_id
                            && steered.turn_id == turn_id
                            && steered.status == "accepted"
                    });
                if admitted.is_some() {
                    // Native owns the input now (an accepted steer also queues
                    // for model delivery): never submit it again. Any other
                    // echo-clean status (e.g. an undocumented `queued`) has no
                    // measured landing evidence, so it reads back below instead
                    // of settling applied unseen.
                    let mut result = json!({
                        "state": "applied",
                        "command_id": params.command_id.clone(),
                        "turn_id": turn_id,
                    });
                    attach_steer_settlement(&mut result, Some(true), shape.clone(), None);
                    return Ok(result);
                }
                // Read back a contradictory or malformed response. Muse can
                // publish the input later, so only an exact match settles it.
                let verdict = steer_absorption_readback(
                    &session.native_client,
                    &native_session,
                    &native_command_id,
                )
                .await;
                match verdict {
                    SteerAbsorption::Absorbed => {
                        let mut result = json!({
                            "state": "applied",
                            "command_id": params.command_id.clone(),
                            "turn_id": turn_id,
                        });
                        attach_steer_settlement(&mut result, Some(true), shape, Some(verdict));
                        Ok(result)
                    }
                    SteerAbsorption::NoExactMatch | SteerAbsorption::Unreadable => {
                        let mut result =
                            unknown_control("Muse turn/steer absorption could not be confirmed");
                        attach_steer_settlement(&mut result, None, shape, Some(verdict));
                        eliot_plugin::session::attach_failure_origin(
                            &mut result,
                            "muse",
                            eliot_core::FailureOrigin::HarnessContractMismatch,
                            "docs/harnesses/muse.md#native-mapping: turn/steer result contradicts the submitted command, expected turn or accepted status",
                            &eliot_core::SecretPolicy::new(session.secrets.iter()),
                        );
                        Ok(result)
                    }
                }
            }
        }
    }

    /// Direct `active_turn` inject: one command is one native turn/steer
    /// effect on the captured exact turn. The applied ack carries the typed
    /// context outcome; rejected/unknown results settle unchanged.
    pub(super) async fn inject_active_turn(&mut self, params: AgentCommandParams) -> Result<Value> {
        let args: InjectArgs = serde_json::from_value(params.args.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "inject args are malformed"))?;
        if args.point != InjectPoint::ActiveTurn {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Muse inject point is not available on the active turn",
            ));
        }
        let consumer_id = params.command_id.clone();
        let mut result = self.steer_command(params).await?;
        if result.get("state").and_then(Value::as_str) == Some("applied") {
            result["context_outcome"] = serde_json::to_value(ContextOutcome {
                mechanism: "muse.turn/steer".to_owned(),
                application_point: InjectPoint::ActiveTurn,
                consumer_id,
            })
            .map_err(|_| Error::new(ErrorCode::Internal, "context outcome could not be encoded"))?;
        }
        Ok(result)
    }
}

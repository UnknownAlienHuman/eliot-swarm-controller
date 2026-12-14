//! Native event reduction and the effects committed with each transition.

use crate::{
    Agent, AgentState, Error, ErrorCode, NATIVE_WARNING_EVENT, NativeEvent, NativeWarning,
    PendingRequest, Result, SessionUsage, TurnOutcome, TurnState, TurnUsage,
    UNCLASSIFIED_NATIVE_EVENT, api, context, empty_object, limits, routing,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Store-facing facts derived by the reducer; callers persist them atomically with
/// the event and next Agent projection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "effect", rename_all = "snake_case")]
pub enum Effect {
    CommandTurnAssociated {
        command_id: String,
        turn_id: String,
        /// Effort the native turn request actually carried, when the plugin
        /// reported one. `None` invents nothing: the Store keeps the
        /// overlay value it already retained.
        #[serde(default)]
        effort: Option<String>,
    },
    /// The harness started this turn by itself; no command caused it.
    NativeTurnStarted {
        turn_id: String,
        trigger: String,
    },
    /// Native reclaimed a queued submit: its pre-minted turn never runs and
    /// no turn.started or turn.completed will follow for it. Settles the
    /// stranded send instead of leaving it dispatched forever.
    CommandTurnUnqueued {
        command_id: String,
        turn_id: String,
    },
    RequestPending {
        request_id: String,
        turn_id: String,
        pending: bool,
        #[serde(default)]
        kind: Option<String>,
        #[serde(default)]
        details: Option<Value>,
    },
    RequestClosed {
        request_id: String,
        turn_id: String,
    },
    MessageCompleted {
        command_id: Option<String>,
        turn_id: String,
        text: String,
    },
    TurnTerminal {
        command_id: Option<String>,
        turn_id: String,
        state: TurnState,
        status: Option<String>,
        #[serde(default)]
        outcome: Option<TurnOutcome>,
        #[serde(default)]
        native_status: Option<String>,
        final_text: Option<String>,
        #[serde(default)]
        usage: Option<TurnUsage>,
        completed_at: i64,
    },
    SessionUsageUpdated {
        usage: SessionUsage,
    },
}

/// Reduce one already-fenced native fact. Generation and source ownership are
/// checked by the Store before this function is called.
pub fn apply(agent: &Agent, event: &NativeEvent, now: i64) -> Result<(Agent, Vec<Effect>)> {
    if agent.observe_only {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "observer metadata/history cannot reduce controlled native state",
        ));
    }
    if agent.state == AgentState::Unknown {
        return Err(Error::new(
            ErrorCode::Invalid,
            "unknown Agent state requires observe_only",
        ));
    }
    if agent.is_terminal() {
        return Err(Error::new(
            ErrorCode::BadState,
            format!("Agent {} is already terminal", agent.id),
        ));
    }

    let mut next = agent.clone();
    let mut effects = Vec::new();

    match event.kind.as_str() {
        "session.ready" => {
            if agent.state != AgentState::Starting || agent.active_turn.is_some() {
                return Err(bad_state(event, "session.ready requires a starting Agent"));
            }
            if let Some(scope) = optional_native_scope(event)? {
                next.native_scope = Some(scope);
            }
            if let Some(native_ref) = optional_native_ref(event)? {
                next.native_ref = Some(native_ref);
            }
            if let Some(mut effective) = optional_effective(event)? {
                if api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification
                    && let Value::Object(fields) = &mut effective
                {
                    let model = fields.get("model").cloned().unwrap_or(Value::Null);
                    fields.insert("session_admitted_model".to_owned(), model.clone());
                    fields.insert("admitted_model".to_owned(), model);
                }
                next.effective = Some(effective);
            }
            next.state = AgentState::Idle;
        }
        "turn.started" => {
            if agent.state != AgentState::Idle || agent.active_turn.is_some() {
                return Err(bad_state(event, "turn.started requires an idle Agent"));
            }
            let turn_id = required_text(event, "turn_id")?;
            if api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification {
                record_unverified_provider_model(&mut next, None);
            }
            if let Some(trigger) = optional_native_trigger(event)? {
                if event.data.get("command_id").is_some() {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "a self-started native turn has no starting command",
                    ));
                }
                next.state = AgentState::Busy;
                next.active_turn = Some(turn_id.clone());
                effects.push(Effect::NativeTurnStarted { turn_id, trigger });
                next.updated_at = now;
                return Ok((next, effects));
            }
            let command_id = required_text(event, "command_id")?;
            let effort = optional_observed_effort(event)?;
            let model = optional_observed_model(event)?;
            next.state = AgentState::Busy;
            next.active_turn = Some(turn_id.clone());
            // Refresh the admitted native settings when the harness reports
            // what the native turn runs under (Codex reports the model and
            // effort its turn request carried, only under a `configure`
            // overlay; Muse reports the carried effort under an overlay): the
            // exact-turn association acknowledges native admission of those
            // values, so they read back verified as carried. Absent fields
            // invent nothing and a missing `effective` object is never
            // fabricated: only launch readback creates it.
            if let Some(Value::Object(effective)) = next.effective.as_mut() {
                if let Some(model) = model.as_deref() {
                    effective.insert("model".to_owned(), Value::String(model.to_owned()));
                    effective.insert("model_verified".to_owned(), Value::Bool(true));
                }
                if let Some(effort) = effort.as_deref() {
                    effective.insert("effort".to_owned(), Value::String(effort.to_owned()));
                    effective.insert("effort_verified".to_owned(), Value::Bool(true));
                }
            }
            effects.push(Effect::CommandTurnAssociated {
                command_id,
                turn_id,
                effort,
            });
        }
        "turn.input_bound" => {
            // A send the harness merged into its running self-started turn.
            // Store proves the turn is native and still has no command.
            require_live_turn(agent, event)?;
            effects.push(Effect::CommandTurnAssociated {
                command_id: required_text(event, "command_id")?,
                turn_id: required_text(event, "turn_id")?,
                effort: None,
            });
        }
        "turn.unqueued" => {
            // Native reclaimed a queued submit before launch. No agent state
            // moves: the pre-minted turn never ran, and the agent may be
            // busy with another turn by now. Store settles the stranded
            // send from its dispatched state.
            effects.push(Effect::CommandTurnUnqueued {
                command_id: required_text(event, "command_id")?,
                turn_id: required_text(event, "turn_id")?,
            });
        }
        "turn.model_observed" => {
            require_live_turn(agent, event)?;
            if api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification {
                if let Some(mismatch) = event.data.get("model_mismatch") {
                    let mismatch: routing::ProviderModelMismatch =
                        serde_json::from_value(mismatch.clone()).map_err(|_| {
                            Error::new(
                                ErrorCode::Invalid,
                                "invalid provider model mismatch evidence",
                            )
                        })?;
                    mismatch.validate()?;
                    if let Some(Value::Object(effective)) = next.effective.as_mut() {
                        effective.insert("model".to_owned(), Value::Null);
                        effective.insert("model_verified".to_owned(), Value::Bool(false));
                        effective.remove("model_unverified_reason");
                        effective.insert(
                            "model_mismatch".to_owned(),
                            Value::String(mismatch.reason()),
                        );
                    }
                } else if event.data["model_unverified_reason"].as_str()
                    == Some(routing::PROVIDER_MODEL_UNNAMED)
                {
                    record_unverified_provider_model(
                        &mut next,
                        Some(routing::PROVIDER_MODEL_UNNAMED),
                    );
                } else {
                    record_serving_model(&mut next, required_text(event, "model")?);
                }
            } else {
                record_serving_model(&mut next, required_text(event, "model")?);
            }
        }
        "turn.notice" => {
            require_live_turn(agent, event)?;
            let notice: api::NativeNotice = serde_json::from_value(event.data.clone())
                .map_err(|_| Error::new(ErrorCode::Invalid, "native notice schema is invalid"))?;
            notice.validate()?;
            if notice.turn_id != required_text(event, "turn_id")? {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "native notice turn binding is inconsistent",
                ));
            }
        }
        "message.completed" => {
            require_live_turn(agent, event)?;
            let command_id = optional_command_id(event)?;
            let turn_id = required_text(event, "turn_id")?;
            let text = required_text(event, "text")?;
            if let Some(model) = optional_observed_model(event)? {
                record_serving_model(&mut next, model);
            }
            effects.push(Effect::MessageCompleted {
                command_id,
                turn_id,
                text,
            });
        }
        "request.opened" => {
            require_live_turn(agent, event)?;
            let request_id = required_text(event, "request_id")?;
            let turn_id = required_text(event, "turn_id")?;
            let kind = required_text(event, "kind")?;
            let mut details = optional_details(event)?;
            if let Some(existing) = agent.pending.iter().find(|p| p.id == request_id) {
                // Same binding, new offer: a harness may re-open its exact pending
                // id with updated details proven from its authentic native stream
                // (Muse multi-stage advances its current requirement this way).
                // Conflicting bindings still fail; identical replays stay idempotent.
                if existing.turn_id != turn_id || existing.kind != kind {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        format!(
                            "request.opened {request_id} conflicts with pending request for Agent {}",
                            agent.id
                        ),
                    ));
                }
                if let Some(refusal) = existing.details.get("guard_refusal")
                    && let Some(current) = details.as_object_mut()
                {
                    current.insert("guard_refusal".to_owned(), refusal.clone());
                }
                if existing.details != details
                    && let Some(slot) = next.pending.iter_mut().find(|p| p.id == request_id)
                {
                    slot.details = details.clone();
                }
                // State follows the pending set: open requests imply waiting.
                next.state = AgentState::Waiting;
                effects.push(Effect::RequestPending {
                    request_id,
                    turn_id,
                    pending: true,
                    kind: Some(kind),
                    details: Some(details),
                });
            } else {
                next.pending.push(PendingRequest {
                    id: request_id.clone(),
                    turn_id: turn_id.clone(),
                    kind: kind.clone(),
                    details: details.clone(),
                });
                next.state = AgentState::Waiting;
                effects.push(Effect::RequestPending {
                    request_id,
                    turn_id,
                    pending: true,
                    kind: Some(kind),
                    details: Some(details),
                });
            }
        }
        "request.resolved" | "request.closed" => {
            require_live_turn(agent, event)?;
            if event.kind == "request.closed" && event.data.get("command_id").is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "request.closed must not acknowledge a command",
                ));
            }
            if agent.state != AgentState::Waiting {
                return Err(bad_state(
                    event,
                    "request completion requires a waiting Agent",
                ));
            }
            let request_id = required_text(event, "request_id")?;
            let turn_id = required_text(event, "turn_id")?;
            let Some(pos) = agent
                .pending
                .iter()
                .position(|p| p.id == request_id && p.turn_id == turn_id)
            else {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    format!(
                        "{} {request_id} is not pending for Agent {} turn {turn_id}",
                        event.kind, agent.id
                    ),
                ));
            };
            next.pending.remove(pos);
            next.state = if next.pending.is_empty() {
                AgentState::Busy
            } else {
                AgentState::Waiting
            };
            if event.kind == "request.closed" {
                effects.push(Effect::RequestClosed {
                    request_id,
                    turn_id,
                });
            } else {
                effects.push(Effect::RequestPending {
                    request_id,
                    turn_id,
                    pending: false,
                    kind: None,
                    details: None,
                });
            }
        }
        "turn.completed" => {
            require_live_turn(agent, event)?;
            if event
                .data
                .get("native_followup_pending")
                .is_some_and(|pending| !pending.is_boolean())
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "turn.completed native_followup_pending must be a boolean",
                ));
            }
            let terminal = native_turn_terminal(event, now)?;
            if api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification
                && event.data["model_unverified_reason"].as_str()
                    == Some(routing::PROVIDER_MODEL_UNNAMED)
            {
                record_unverified_provider_model(&mut next, Some(routing::PROVIDER_MODEL_UNNAMED));
            }
            // A harness-observed MCP inventory rides the terminal the same
            // way an observed model rides its message: merged as the only
            // change into the effective set, so a proven readback surfaces
            // while an unobserved one stays unknown.
            if let Some((servers, verified)) = optional_observed_mcp_servers(event)? {
                match &mut next.effective {
                    Some(Value::Object(effective)) => {
                        effective.insert("mcp_servers".to_owned(), servers);
                        effective.insert("mcp_servers_verified".to_owned(), Value::Bool(verified));
                    }
                    None => {
                        let mut effective = serde_json::Map::new();
                        effective.insert("mcp_servers".to_owned(), servers);
                        effective.insert("mcp_servers_verified".to_owned(), Value::Bool(verified));
                        next.effective = Some(Value::Object(effective));
                    }
                    Some(_) => {}
                }
            }
            next.state = AgentState::Idle;
            next.active_turn = None;
            next.pending.clear();
            effects.push(terminal);
        }
        "turn.unknown" => {
            // Live-host projection loss with failed view recovery: settle only
            // the active turn unknown. The host stays alive for stop/readback
            // and owner resolution, but the uncertain turn still fences the
            // next turn: a later send queues behind the unknown-turn gate
            // until the turn is explicitly resolved. Never a success or
            // failure outcome.
            require_live_turn(agent, event)?;
            let command_id = optional_command_id(event)?;
            let turn_id = required_text(event, "turn_id")?;
            // An inactivity verdict says nothing about native termination.
            // Preserve the live binding and its pending requests so exact
            // later facts can still be committed.
            if event.data["reason"].as_str() != Some(limits::NATIVE_PROGRESS_STALLED_REASON) {
                next.state = AgentState::Idle;
                next.active_turn = None;
                next.pending.clear();
            }
            effects.push(Effect::TurnTerminal {
                command_id,
                turn_id,
                state: TurnState::Unknown,
                status: None,
                outcome: Some(TurnOutcome::Unknown),
                native_status: None,
                final_text: None,
                usage: None,
                completed_at: now,
            });
        }
        "session.ended" => {
            if !matches!(
                agent.state,
                AgentState::Starting | AgentState::Idle | AgentState::Busy | AgentState::Waiting
            ) {
                return Err(bad_state(event, "session.ended requires a live Agent"));
            }
            if let Some(turn_id) = &agent.active_turn {
                if !matches!(agent.state, AgentState::Busy | AgentState::Waiting) {
                    return Err(bad_state(
                        event,
                        "an active turn requires a busy or waiting Agent",
                    ));
                }
                effects.push(Effect::TurnTerminal {
                    command_id: None,
                    turn_id: turn_id.clone(),
                    state: TurnState::Unknown,
                    status: None,
                    outcome: None,
                    native_status: None,
                    final_text: None,
                    usage: None,
                    completed_at: now,
                });
            }
            next.state = AgentState::Stopped;
            next.active_turn = None;
            next.pending.clear();
        }
        "tool.started" | "tool.completed" | "hook.before_tool" => {
            // Pure watch facts: exact active-turn binding only, no state change.
            require_live_turn(agent, event)?;
        }
        "quota.observed" => {
            let observation: api::harness::QuotaObservation =
                serde_json::from_value(
                    event.data.get("observation").cloned().ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "quota observation absent")
                    })?,
                )
                .map_err(|_| Error::new(ErrorCode::Invalid, "quota observation schema invalid"))?;
            observation.validate()?;
        }
        "session.usage" => {
            // Session-scoped usage snapshot for this Agent generation: no
            // turn binding (occupancy and cumulative cost are not turn
            // expenditure) and no projection change beyond the snapshot
            // itself. Turn-scoped validation stays unchanged.
            let mut usage = optional_session_usage(event)?.ok_or_else(|| {
                Error::new(ErrorCode::Invalid, "session.usage requires a usage object")
            })?;
            usage.validate()?;
            usage.retain_valid_context();
            if usage.observed_at.is_none() {
                usage.observed_at = event.ts.or(Some(now));
            }
            effects.push(Effect::SessionUsageUpdated { usage });
        }
        // Store verifies the original terminal turn before merging usage.
        "turn.usage" => {}
        "session.context.compacted" => {
            if event.data.get("turn_id").is_some() {
                require_live_turn(agent, event)?;
            }
        }
        NATIVE_WARNING_EVENT => {
            NativeWarning::validate_data(&event.data, agent.native_ref.as_deref())?;
        }
        UNCLASSIFIED_NATIVE_EVENT => {}
        "tool.file.edited" => {
            require_live_turn(agent, event)?;
        }
        "tool.background_ended" => {
            // A harness background task can outlive the turn that started it.
            required_text(event, "turn_id")?;
            required_text(event, "item_id")?;
        }
        "hook.before_model" | "hook.after_tool" => {
            // Receipt authority stays in Store settlement: selection
            // (claim) requires the exact active turn, but a confirmed
            // receipt may reconcile a claimed Unknown after its native
            // terminal won the race. Store proves the exact claim,
            // generation and captured turn record; no projection change.
            required_text(event, "turn_id")?;
        }
        kind => {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("unsupported native event kind: {kind}"),
            ));
        }
    }

    next.updated_at = now;
    Ok((next, effects))
}

/// Advisory code carried by the existing rollback-compatible native warning.
pub const MUSE_WORKFLOW_CHILD_CODE: &str = "muse_workflow_child";

/// Parent binding of an observational workflow revision. A child has no
/// independent control, turn, or session identity in Swarm.
pub fn workflow_child_parent(data: &Value) -> Result<(&str, &str)> {
    let text = |key: &str| {
        data[key]
            .as_str()
            .filter(|value| !value.trim().is_empty() && !value.chars().any(char::is_control))
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "invalid native workflow child fact"))
    };
    for key in ["workflow_run_id", "item_id", "child_id", "status"] {
        text(key)?;
    }
    if data["revision"]
        .as_i64()
        .is_none_or(|revision| revision <= 0)
        || data["attempt"].as_i64().is_none()
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid native workflow child revision",
        ));
    }
    Ok((text("session_id")?, text("turn_id")?))
}

fn record_serving_model(agent: &mut Agent, model: String) {
    if let Value::Object(effective) = agent.effective.get_or_insert_with(empty_object) {
        effective.insert("model".to_owned(), Value::String(model));
        effective.insert("model_verified".to_owned(), Value::Bool(true));
        effective.remove("model_unverified_reason");
        effective.remove("model_mismatch");
    }
}

fn record_unverified_provider_model(agent: &mut Agent, reason: Option<&str>) {
    if let Some(Value::Object(effective)) = agent.effective.as_mut() {
        let model = effective
            .get("admitted_model")
            .cloned()
            .unwrap_or(Value::Null);
        effective.insert("model".to_owned(), model);
        effective.insert("model_verified".to_owned(), Value::Bool(false));
        if let Some(reason) = reason {
            effective.insert(
                "model_unverified_reason".to_owned(),
                Value::String(reason.to_owned()),
            );
        } else {
            effective.remove("model_unverified_reason");
        }
    }
}

/// An adapter's exact-turn `turn.completed` for a turn the daemon's recovery
/// already settled `unknown` in this live generation. The terminal is
/// evidence that resolves that turn (docs/spec/api.md, turn resolution): it
/// returns the same turn-terminal effect as the live terminal, while the
/// projection stays unchanged because the turn left it at settlement. The
/// Store proves the stored recovery settlement and the exact send binding
/// in the same transaction before using this.
pub fn resolve_recovered_turn(agent: &Agent, event: &NativeEvent, now: i64) -> Result<Effect> {
    if agent.observe_only {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "observer metadata/history cannot reduce controlled native state",
        ));
    }
    if agent.state == AgentState::Unknown || agent.is_terminal() {
        return Err(bad_state(event, "turn resolution requires a live Agent"));
    }
    if event.kind != "turn.completed" {
        return Err(bad_state(
            event,
            "only a native turn.completed resolves a recovered turn",
        ));
    }
    if agent.active_turn.as_deref() == Some(required_text(event, "turn_id")?.as_str()) {
        return Err(bad_state(event, "the active turn settles through apply"));
    }
    // Validated like the live terminal; session metadata is not merged.
    optional_observed_mcp_servers(event)?;
    native_turn_terminal(event, now)
}

/// The turn-terminal effect a native `turn.completed` carries.
fn native_turn_terminal(event: &NativeEvent, now: i64) -> Result<Effect> {
    Ok(Effect::TurnTerminal {
        command_id: optional_command_id(event)?,
        turn_id: required_text(event, "turn_id")?,
        state: TurnState::Completed,
        status: Some(required_text(event, "status")?),
        outcome: optional_outcome(event)?,
        native_status: optional_native_status(event)?,
        final_text: optional_text(event, "final_text")?,
        usage: optional_usage(event)?,
        completed_at: now,
    })
}

fn require_live_turn(agent: &Agent, event: &NativeEvent) -> Result<()> {
    let turn_id = required_text(event, "turn_id")?;
    if agent.active_turn.as_deref() != Some(turn_id.as_str()) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            format!(
                "{} turn_id does not match Agent {} active turn",
                event.kind, agent.id
            ),
        ));
    }
    if !matches!(agent.state, AgentState::Busy | AgentState::Waiting) {
        return Err(bad_state(event, "event requires a busy or waiting Agent"));
    }
    Ok(())
}

fn required_text(event: &NativeEvent, field: &str) -> Result<String> {
    event
        .data
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{} requires non-empty string field {field}", event.kind),
            )
        })
}

/// The bound send of a turn fact. Only a self-started native turn omits it,
/// which Store proves against the exact turn row.
fn optional_command_id(event: &NativeEvent) -> Result<Option<String>> {
    if event.data.get("command_id").is_none() {
        return Ok(None);
    }
    required_text(event, "command_id").map(Some)
}

/// Bounded label of what started a native turn, kept for readback.
fn optional_native_trigger(event: &NativeEvent) -> Result<Option<String>> {
    const MAX_NATIVE_TRIGGER_BYTES: usize = 64;
    if event.data.get("native_trigger").is_none() {
        return Ok(None);
    }
    let trigger = required_text(event, "native_trigger")?;
    if trigger.len() > MAX_NATIVE_TRIGGER_BYTES || trigger.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "turn.started native_trigger must be a short plain label",
        ));
    }
    Ok(Some(trigger))
}

/// Merge source for a harness-observed MCP inventory carried on a turn
/// terminal (Claude `system`/`init` via its plugin): an array of
/// `{name, status}` objects plus the verification flag. Absent together
/// means unobserved (no merge); a half-present or malformed pair is an
/// invalid event, never a silent partial readback.
fn optional_observed_mcp_servers(event: &NativeEvent) -> Result<Option<(Value, bool)>> {
    const MAX_MERGED_MCP_SERVERS: usize = 1024;
    const MAX_MERGED_MCP_TEXT_LEN: usize = 256;
    let servers = event.data.get("mcp_servers");
    let verified = event.data.get("mcp_servers_verified");
    match (servers, verified) {
        (None | Some(Value::Null), None | Some(Value::Null)) => Ok(None),
        (Some(Value::Array(entries)), Some(Value::Bool(verified))) => {
            if entries.len() > MAX_MERGED_MCP_SERVERS {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("{} field mcp_servers exceeds its bound", event.kind),
                ));
            }
            for entry in entries {
                let valid = entry.as_object().is_some_and(|object| {
                    object
                        .get("name")
                        .and_then(Value::as_str)
                        .is_some_and(|name| {
                            !name.trim().is_empty() && name.len() <= MAX_MERGED_MCP_TEXT_LEN
                        })
                        && object
                            .get("status")
                            .and_then(Value::as_str)
                            .is_some_and(|status| {
                                !status.trim().is_empty() && status.len() <= MAX_MERGED_MCP_TEXT_LEN
                            })
                });
                if !valid {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        format!(
                            "{} field mcp_servers must be name/status objects",
                            event.kind
                        ),
                    ));
                }
            }
            Ok(Some((Value::Array(entries.clone()), *verified)))
        }
        _ => Err(Error::new(
            ErrorCode::Invalid,
            format!(
                "{} fields mcp_servers and mcp_servers_verified must be a server array and a boolean together",
                event.kind
            ),
        )),
    }
}

fn optional_observed_model(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("model") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.trim().is_empty() => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field model must be a string", event.kind),
        )),
    }
}

fn optional_observed_effort(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("effort") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.trim().is_empty() => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field effort must be a string", event.kind),
        )),
    }
}

fn optional_outcome(event: &NativeEvent) -> Result<Option<TurnOutcome>> {
    match event.data.get("outcome") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => TurnOutcome::parse(value).map(Some).ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!(
                    "{} field outcome must be a canonical turn outcome",
                    event.kind
                ),
            )
        }),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field outcome must be a string", event.kind),
        )),
    }
}

fn optional_native_status(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("native_status") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!(
                "{} field native_status must be a non-empty string",
                event.kind
            ),
        )),
    }
}

fn optional_text(event: &NativeEvent, field: &str) -> Result<Option<String>> {
    match event.data.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field {field} must be a string", event.kind),
        )),
    }
}

fn optional_usage(event: &NativeEvent) -> Result<Option<TurnUsage>> {
    match event.data.get("usage") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(_)) => {
            serde_json::from_value(event.data["usage"].clone()).map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    format!("{} field usage must be a usage object", event.kind),
                )
            })
        }
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field usage must be a usage object", event.kind),
        )),
    }
}

fn optional_session_usage(event: &NativeEvent) -> Result<Option<SessionUsage>> {
    match event.data.get("usage") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(_)) => {
            serde_json::from_value(event.data["usage"].clone()).map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    format!("{} field usage must be a session usage object", event.kind),
                )
            })
        }
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field usage must be a session usage object", event.kind),
        )),
    }
}

fn optional_native_scope(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("native_scope") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!(
                "{} field native_scope must be a non-empty string",
                event.kind
            ),
        )),
    }
}

fn optional_native_ref(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("native_ref") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field native_ref must be a non-empty string", event.kind),
        )),
    }
}

fn optional_effective(event: &NativeEvent) -> Result<Option<Value>> {
    match event.data.get("effective") {
        None | Some(Value::Null) => Ok(None),
        Some(effective @ Value::Object(_)) => {
            context::validate_steer_delivery(effective)?;
            Ok(Some(effective.clone()))
        }
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field effective must be an object", event.kind),
        )),
    }
}

fn optional_details(event: &NativeEvent) -> Result<Value> {
    match event.data.get("details") {
        None | Some(Value::Null) => Ok(empty_object()),
        Some(Value::Object(_)) => Ok(event.data["details"].clone()),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field details must be an object", event.kind),
        )),
    }
}

fn bad_state(event: &NativeEvent, message: &str) -> Error {
    Error::new(ErrorCode::BadState, format!("{}: {message}", event.kind))
}

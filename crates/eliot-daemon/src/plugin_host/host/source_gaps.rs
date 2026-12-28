use super::*;
use crate::rpc_latency::StoreChecks as _;

impl PluginHost {
    pub(crate) fn take_late_batch_cause(&self, agent: &str, generation: i64) -> Option<String> {
        self.state
            .late_batch_causes
            .lock_recover()
            .remove(&AgentKey {
                id: agent.to_owned(),
                generation,
            })
    }
}

pub(super) fn late_batch_error(
    state: &Weak<HostState>,
    agent_id: &str,
    generation: i64,
    cause: &str,
) -> Error {
    if let Some(state) = state.upgrade() {
        state.late_batch_causes.lock_recover().insert(
            AgentKey {
                id: agent_id.to_owned(),
                generation,
            },
            cause.to_owned(),
        );
    }
    Error::new(
        ErrorCode::Unknown,
        format!("events.put outcome unknown: {cause}"),
    )
}

pub(super) fn record_store_batch_rejection(
    credentials: &[String],
    key: &AgentKey,
    source: &str,
    batch_id: &str,
    event_kind: &str,
    cause: &str,
    error: &Error,
) {
    let policy = SecretPolicy::new(credentials.iter());
    let generation = key.generation.to_string();
    let code = format!("events_put_{}", safe_cause_code(cause));
    let validation = safe_store_validation_reason(error);
    let outcome = match error.code.as_str() {
        "unknown" | "busy" | "not_allowed" | "stale_generation" => error.code.as_str(),
        _ => "rejected",
    };
    let mut safe_error = error.clone();
    // These Store locations carry fixed diagnostics or a SQLite result code.
    // Other messages may quote rejected event data.
    let safe_store_detail = matches!(
        error.failure_where.as_deref(),
        Some(
            "store.sqlite.corruption"
                | "store.sqlite.constraint"
                | "store.sqlite.statement"
                | "store.sqlite.mapping"
                | "store.source_batch.message"
                | "store.source_batch.receipt"
                | "store.writer_fence"
        )
    );
    if !safe_store_detail {
        *safe_error.message = validation.clone();
    }
    safe_error.diagnostics.clear();
    safe_error.origin_evidence = None;
    crate::logging::record(
        &policy,
        code.as_str(),
        &[
            ("agent_id", &key.id),
            ("generation", &generation),
            ("source", source),
            ("batch_id", batch_id),
            ("event_kind", event_kind),
            ("validation", &validation),
            ("outcome", outcome),
        ],
        Some(&safe_error),
    );
}

fn safe_store_validation_reason(error: &Error) -> String {
    if error.code != ErrorCode::Invalid {
        return "store_error".to_owned();
    }
    let message = error.message.as_str();
    if message == "native batch must contain an event" {
        return "empty_batch".to_owned();
    }
    if message == "unknown Agent state requires observe_only" {
        return "unknown_agent_state".to_owned();
    }
    if message == "request.closed must not acknowledge a command" {
        return "request_closed_command_id_present".to_owned();
    }
    if message.contains(" requires non-empty string field ") {
        return "required_field_missing".to_owned();
    }
    if message.ends_with(" must be a string") {
        return "field_not_string".to_owned();
    }
    if message.ends_with(" must be an object") || message.ends_with(" must be a usage object") {
        return "field_shape_invalid".to_owned();
    }
    if message.ends_with(" must be a non-empty string") {
        return "field_value_invalid".to_owned();
    }
    "invalid_unclassified".to_owned()
}

pub(super) fn safe_cause_code(code: &str) -> String {
    let safe: String = code
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || *character == '_')
        .take(48)
        .collect();
    if safe.is_empty() {
        "store_error".to_owned()
    } else {
        safe
    }
}

pub(super) async fn record_source_gap(
    store: &StoreHandle,
    bus: &Bus,
    params: Value,
    binding: source_handoff::SourceBinding<'_>,
    credentials: &[String],
    until: Instant,
) -> Result<Value> {
    let boundary: Option<eliot_core::CompactionGapBoundary> = params
        .get("compaction_boundary")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| {
            Error::new(
                ErrorCode::Invalid,
                "source.gap compaction boundary is malformed",
            )
        })?;
    let mut gap: SourceGap = serde_json::from_value(params)
        .map_err(|_| Error::new(ErrorCode::Invalid, "source.gap params are malformed"))?;
    if gap.agent_id != binding.agent_id || gap.generation != binding.generation {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "source.gap binding does not match this Agent generation",
        ));
    }
    // Redaction changes only reason; immutable binding validation stays above.
    redact_source_gap(&mut gap, credentials)?;
    let (result, write_faulted, can_continue) = {
        let mut store = timeout_at(until, store.admission()).await.map_err(|_| {
            Error::new(
                ErrorCode::Busy,
                "Store lock deadline elapsed for source.gap",
            )
        })?;
        let can_continue = match &boundary {
            Some(boundary) => allow_compaction_gap(&store, &gap, boundary)?,
            None => false,
        };
        let result = store.record_controlled_source_gap(gap, can_continue, now_ms());
        if let Ok(change) = &result {
            bus.publish(&change.events);
        }
        (result, store.is_write_faulted(), can_continue)
    };
    match result {
        Ok(change) => {
            let ack: SourceGapAck = change.value;
            let mut encoded = serde_json::to_value(ack).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "source.gap acknowledgement could not be encoded",
                )
            })?;
            if boundary.is_some() {
                encoded["can_continue"] = json!(can_continue);
            }
            Ok(encoded)
        }
        Err(_) if write_faulted => Err(Error::new(
            ErrorCode::Unknown,
            "source.gap outcome is unknown",
        )),
        Err(error) => Err(redact_native_error(error, credentials)),
    }
}

fn allow_compaction_gap(
    store: &impl crate::rpc_latency::StoreChecks,
    gap: &SourceGap,
    boundary: &eliot_core::CompactionGapBoundary,
) -> Result<bool> {
    let from = gap
        .from
        .as_deref()
        .and_then(|value| value.parse::<u64>().ok());
    let to = gap
        .to
        .as_deref()
        .and_then(|value| value.parse::<u64>().ok());
    if gap.source != "stream"
        || to.is_none()
        || from.and_then(|seq| seq.checked_add(1)) != to
        || !boundary
            .start_seq
            .zip(from)
            .is_some_and(|(start, missing)| start < missing)
        || !boundary.usage.as_ref().is_some_and(|usage| {
            [
                usage.cost,
                usage.input_tokens,
                usage.output_tokens,
                usage.reasoning_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens,
            ]
            .into_iter()
            .all(|value| value.is_finite() && value >= 0.0)
        })
    {
        return Ok(false);
    }
    let Some(agent) = store.get_agent(&gap.agent_id)?.filter(|agent| {
        HarnessCapabilities::of(&agent.harness).compaction_gap_recovery
            && agent.generation == gap.generation
            && agent.native_ref.as_deref() == Some(boundary.native_ref.as_str())
    }) else {
        return Ok(false);
    };
    match &boundary.activity {
        Some(eliot_core::CompactionActivity::Turn { turn_id }) => {
            Ok(agent.active_turn.as_deref() == Some(turn_id.as_str()))
        }
        Some(eliot_core::CompactionActivity::Command { command_id })
            if agent.state == eliot_core::AgentState::Idle && agent.active_turn.is_none() =>
        {
            Ok(store.get_command(command_id)?.is_some_and(|command| {
                command.verb == "compact"
                    && command.target.as_deref() == Some(gap.agent_id.as_str())
                    && command.generation == Some(gap.generation)
                    && command.state == eliot_core::CommandState::Dispatched
            }))
        }
        _ => Ok(false),
    }
}

pub(super) fn redact_source_gap(gap: &mut SourceGap, credentials: &[String]) -> Result<()> {
    let policy = SecretPolicy::new(credentials);
    if [&gap.gap_id, &gap.agent_id, &gap.source]
        .into_iter()
        .chain(gap.families.iter())
        .any(|value| policy.contains_sensitive_output(value))
        || [&gap.from, &gap.to]
            .into_iter()
            .flatten()
            .any(|value| policy.contains_sensitive_output(value))
    {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "native source payload contains a credential in immutable metadata",
        ));
    }
    gap.reason = policy.redact_text(&gap.reason);
    Ok(())
}

pub(super) fn source_state_binding(
    params: &Value,
    expected_agent: &str,
    expected_generation: i64,
) -> Result<String> {
    let object = params
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "source.state params must be an object"))?;
    if object
        .keys()
        .any(|key| !["agent_id", "generation", "source"].contains(&key.as_str()))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "source.state contains an unsupported field",
        ));
    }
    let agent = object
        .get("agent_id")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "source.state requires agent_id"))?;
    if agent != expected_agent {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "source.state is outside this plugin's Agent binding",
        ));
    }
    let generation = object
        .get("generation")
        .and_then(Value::as_i64)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "source.state requires generation"))?;
    if generation != expected_generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "source.state generation does not match this plugin instance",
        ));
    }
    object
        .get("source")
        .and_then(Value::as_str)
        .filter(|source| !source.trim().is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "source.state requires source"))
}

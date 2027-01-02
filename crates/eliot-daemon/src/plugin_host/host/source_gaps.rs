use super::*;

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

pub(super) fn source_state(source: &EventSource, params: Value) -> Result<Value> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        agent_id: String,
        generation: i64,
        source: String,
    }
    let request: Request = serde_json::from_value(params)
        .map_err(|_| Error::new(ErrorCode::Invalid, "malformed source.state"))?;
    let key = &source.key;
    let mut state = source.store.read(|s| {
        if request.agent_id == key.id && request.generation == key.generation {
            s.read_source_state(&key.id, key.generation, &request.source)
        } else {
            s.read_native_child_source_state(
                &key.id,
                key.generation,
                &request.agent_id,
                request.generation,
                &request.source,
            )
        }
    })?;
    crate::redaction::redact_value(&mut state, &source.source_credentials);
    Ok(state)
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
    redact_source_gap(&mut gap, credentials)?;
    let mut store = timeout_at(until, store.admission())
        .await
        .map_err(|_| Error::new(ErrorCode::Busy, "source.gap deadline elapsed"))?;
    let can_continue = match &boundary {
        Some(boundary)
            if gap.agent_id == binding.agent_id && gap.generation == binding.generation =>
        {
            allow_compaction_gap(store.read()?, &gap, boundary)?
        }
        _ => false,
    };
    let change = store.write(|s, now| {
        s.record_source_gap(
            (binding.agent_id, binding.generation),
            gap,
            (!can_continue).then_some("error"),
            now,
        )
    })?;
    bus.publish(&change.events);
    let mut ack = json!(change.value);
    if boundary.is_some() {
        ack["can_continue"] = json!(can_continue);
    }
    Ok(ack)
}

fn allow_compaction_gap(
    store: &eliot_store::Store,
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

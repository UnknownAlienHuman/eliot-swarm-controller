use super::*;

pub(crate) struct TurnUsageSnapshots {
    baseline: NativeTokenUsageDelta,
    latest: NativeTokenUsageDelta,
}

impl TurnUsageSnapshots {
    fn new(total: NativeTokenUsageDelta, last: &NativeTokenUsageDelta) -> Self {
        Self {
            baseline: difference(&total, last),
            latest: total,
        }
    }

    pub(crate) fn expenditure(&self) -> Option<TurnUsage> {
        turn_usage_from_delta(&difference(&self.latest, &self.baseline))
    }
}

pub(crate) fn observe_turn_usage(
    snapshots: &mut Option<TurnUsageSnapshots>,
    report: &NativeThreadTokenUsage,
) -> bool {
    let Some(total) = report
        .total
        .as_ref()
        .filter(|_| report.last.has_response_counters())
    else {
        return false;
    };
    match snapshots {
        Some(snapshots) if &snapshots.latest == total => return false,
        Some(snapshots) => snapshots.latest = total.clone(),
        None => *snapshots = Some(TurnUsageSnapshots::new(total.clone(), &report.last)),
    }
    true
}

pub(super) fn late_turn_report(
    thread: &str,
    turn: &str,
    usage: &TurnUsage,
) -> Result<(String, Value)> {
    let native_id = event_id(
        thread,
        turn,
        &ulid::Ulid::generate().to_string(),
        "turn.usage",
    )?;
    Ok((native_id, json!({"turn_id": turn, "usage": usage})))
}

fn difference(
    total: &NativeTokenUsageDelta,
    last: &NativeTokenUsageDelta,
) -> NativeTokenUsageDelta {
    let base = |total: Option<i64>, last: Option<i64>| match (total, last) {
        (Some(total), Some(last)) if total >= 0 && last >= 0 && total >= last => Some(total - last),
        _ => None,
    };
    NativeTokenUsageDelta {
        input_tokens: base(total.input_tokens, last.input_tokens),
        cached_input_tokens: base(total.cached_input_tokens, last.cached_input_tokens),
        output_tokens: base(total.output_tokens, last.output_tokens),
        reasoning_output_tokens: base(total.reasoning_output_tokens, last.reasoning_output_tokens),
        total_tokens: base(total.total_tokens, last.total_tokens),
        cache_write_input_tokens: base(
            total.cache_write_input_tokens,
            last.cache_write_input_tokens,
        ),
    }
}

fn turn_usage_from_delta(delta: &NativeTokenUsageDelta) -> Option<TurnUsage> {
    TurnUsage::from_native(
        "turn",
        TurnUsage {
            input_tokens: delta.input_tokens,
            output_tokens: delta.output_tokens,
            reasoning_tokens: delta.reasoning_output_tokens,
            cache_read_tokens: delta.cached_input_tokens,
            cache_write_tokens: delta.cache_write_input_tokens,
            total_tokens: delta.total_tokens,
            ..TurnUsage::default()
        },
    )
}

pub(super) fn session_usage_from_token_usage(
    token_usage: &NativeThreadTokenUsage,
    previous: Option<&SessionUsage>,
    context: &mut ContextWindowTracker,
    turn_id: &str,
) -> Option<SessionUsage> {
    let counter = |value: Option<i64>| value.filter(|value| *value >= 0);
    let mut merged = previous.cloned().unwrap_or_default();
    let mut changed = false;
    let last = &token_usage.last;
    let has_response = last.has_response_counters();
    if has_response && let Some(total) = &token_usage.total {
        let totals = SessionTokenTotals {
            input_tokens: counter(total.input_tokens),
            output_tokens: counter(total.output_tokens),
            cache_read_tokens: counter(total.cached_input_tokens),
            cache_write_tokens: counter(total.cache_write_input_tokens),
        };
        if (totals.input_tokens.is_some()
            || totals.output_tokens.is_some()
            || totals.cache_read_tokens.is_some()
            || totals.cache_write_tokens.is_some())
            && merged.cumulative_tokens.as_ref() != Some(&totals)
        {
            merged.cumulative_tokens = Some(totals);
            changed = true;
        }
    }
    changed |= context.observe(
        &mut merged,
        turn_id,
        has_response,
        last.total_tokens,
        token_usage.model_context_window,
    );
    if !changed {
        return None;
    }
    merged.source = Some("codex:thread/tokenUsage/updated".to_owned());
    merged.observed_at = None;
    Some(merged)
}

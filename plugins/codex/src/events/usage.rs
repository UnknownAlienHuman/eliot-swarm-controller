use super::*;

pub(crate) struct TurnUsageSnapshots {
    baseline: NativeTokenUsageDelta,
    latest: NativeTokenUsageDelta,
}

impl TurnUsageSnapshots {
    fn new(total: NativeTokenUsageDelta, last: &NativeTokenUsageDelta) -> Self {
        Self {
            baseline: usage_baseline(&total, last),
            latest: total,
        }
    }

    pub(crate) fn expenditure(&self) -> Option<TurnUsage> {
        turn_expenditure(&self.baseline, &self.latest)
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

/// Read model evidence through the exact child-owned native thread and its
/// own rollout header. This is shared with normal Codex child registration.
pub(crate) async fn read_child_turn_model(
    native: &NativeClient,
    codex_home: &std::path::Path,
    native_ref: &str,
    child_thread: &str,
    turn_id: &str,
    secrets: &[String],
) -> Option<String> {
    let deadline = Instant::now() + std::time::Duration::from_secs(2);
    let value = native
        .call(
            "thread/read",
            json!({"threadId": child_thread, "includeTurns": false}),
            deadline,
        )
        .await
        .ok()?;
    let thread = serde_json::from_value::<crate::native::types::ThreadReadback>(value)
        .ok()?
        .thread;
    if thread.get("id").and_then(Value::as_str) != Some(child_thread) {
        return None;
    }
    let path = thread.get("path").and_then(Value::as_str)?;
    if path.len() > 4096 || path.chars().any(char::is_control) {
        return None;
    }
    let path = std::path::PathBuf::from(path);
    let home = codex_home.to_path_buf();
    let native_ref = native_ref.to_owned();
    let turn_id = turn_id.to_owned();
    let secrets = secrets.to_vec();
    tokio::time::timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || {
            crate::native::turn_model::read_turn_model(
                &path,
                &home,
                &native_ref,
                &turn_id,
                &secrets,
                deadline.into(),
            )
        }),
    )
    .await
    .ok()?
    .ok()?
    .ok()
    .flatten()
}

pub(super) fn late_turn_report(
    thread: &str,
    turn: &str,
    usage: &TurnUsage,
) -> Result<(String, Value)> {
    let digest = crate::discovery::fingerprint(json!({
        "domain": "eliot/codex/late-turn-usage/v1",
        "turn_id": turn,
        "usage": usage,
    }))?;
    let native_id = event_id(thread, turn, &digest, "turn.usage")?;
    Ok((native_id, json!({"turn_id": turn, "usage": usage})))
}

/// Turn-start baseline from the first observed update: cumulative `total`
/// minus that update's per-response `last`, per counter. A counter is
/// baselined only when both snapshots supply a nonnegative value with the
/// total ahead; otherwise that counter stays unprovable (null), never
/// derived.
fn usage_baseline(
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

/// Turn expenditure as latest-minus-baseline per counter. A counter
/// projects only when both snapshots supply it and the latest is still ahead
/// (a backward snapshot stays null, never negative); otherwise that counter
/// is unprovable. Raw `last` deltas are never summed, so a repeated
/// notification cannot inflate the count.
fn turn_expenditure(
    baseline: &NativeTokenUsageDelta,
    latest: &NativeTokenUsageDelta,
) -> Option<TurnUsage> {
    let diff = |latest: Option<i64>, baseline: Option<i64>| match (latest, baseline) {
        (Some(latest), Some(baseline)) if latest >= 0 && baseline >= 0 && latest >= baseline => {
            Some(latest - baseline)
        }
        _ => None,
    };
    turn_usage_from_delta(&NativeTokenUsageDelta {
        input_tokens: diff(latest.input_tokens, baseline.input_tokens),
        cached_input_tokens: diff(latest.cached_input_tokens, baseline.cached_input_tokens),
        output_tokens: diff(latest.output_tokens, baseline.output_tokens),
        reasoning_output_tokens: diff(
            latest.reasoning_output_tokens,
            baseline.reasoning_output_tokens,
        ),
        total_tokens: diff(latest.total_tokens, baseline.total_tokens),
        cache_write_input_tokens: diff(
            latest.cache_write_input_tokens,
            baseline.cache_write_input_tokens,
        ),
    })
}

/// Map one per-turn expenditure delta to `TurnUsage` at `turn` scope. Only
/// genuinely supplied nonnegative counters are mapped; missing values stay
/// null (never zero), and a delta with no usable counter yields no usage at
/// all. `modelContextWindow` capacity never enters this mapping.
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

/// Merge one `thread/tokenUsage/updated` body into the retained session
/// snapshot: the cumulative per-thread `total` replaces the retained
/// cumulative counters (input/output/cache only, never a derived total),
/// The latest response can use an earlier window for the same model or turn.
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

use super::*;

#[cfg(not(windows))]
use std::time::Instant as StdInstant;

#[cfg(windows)]
pub(crate) type TaskClock = u64;
#[cfg(not(windows))]
pub(crate) type TaskClock = StdInstant;

pub(crate) fn task_clock_now() -> Result<TaskClock> {
    #[cfg(windows)]
    {
        eliot_plugin::native_transport::process_birth_boundary()
    }
    #[cfg(not(windows))]
    {
        Ok(StdInstant::now())
    }
}

pub(crate) fn task_active_elapsed_ms(started_at: TaskClock, observed_at: TaskClock) -> Option<u64> {
    #[cfg(windows)]
    {
        observed_at
            .checked_sub(started_at)
            .map(|ticks| ticks / 10_000)
    }
    #[cfg(not(windows))]
    {
        u64::try_from(observed_at.checked_duration_since(started_at)?.as_millis()).ok()
    }
}

pub(crate) struct TaskFactState {
    started_at: TaskClock,
    turn_usage: Option<TurnUsageSnapshots>,
    pub(crate) usage_incomplete: bool,
    pub(crate) terminal: bool,
    tools: BTreeSet<String>,
}

const MAX_ACTIVE_TASK_TOOLS: usize = 1_000;

impl TaskFactState {
    pub(crate) fn new(started_at: TaskClock) -> Self {
        Self {
            started_at,
            turn_usage: None,
            usage_incomplete: false,
            terminal: false,
            tools: BTreeSet::new(),
        }
    }
}

/// Normalize one notification from a Codex TaskAttempt's exact native turn.
///
/// TaskAttempt events are intentionally independent of the Agent event actor:
/// the host binds the returned fact to its authenticated CommandScope and
/// source receipt.  Consequently this function carries only native identity
/// and bounded, structured observations; it never copies native prose (which
/// could contain credentials) or promotes an error message to a provider
/// classification.
pub(crate) fn task_native_fact(
    state: &mut TaskFactState,
    method: &str,
    params: &Value,
    expected_thread: &str,
    expected_turn: &str,
    observed_at: Option<TaskClock>,
    secrets: &SecretPolicy,
) -> Result<Option<eliot_core::NativeEvent>> {
    if expected_thread.trim().is_empty() || expected_turn.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Codex Task fact requires an exact native thread and turn",
        ));
    }

    let malformed = |message: &'static str| Error::new(ErrorCode::NativeProtocol, message);
    let exact = |thread: &str, turn: &str| {
        thread == expected_thread && turn == expected_turn && !turn.trim().is_empty()
    };
    let digest = || {
        crate::discovery::fingerprint(json!({
            "domain": "eliot/codex/task-native-fact/v1",
            "method": method,
            "params": params,
        }))
    };
    let event = |kind: &'static str, item_id: &str, data: Value, ts: Option<i64>| {
        let native_id = event_id(expected_thread, expected_turn, item_id, kind)?;
        let event = eliot_core::NativeEvent {
            kind: kind.to_owned(),
            native_id,
            data,
            ts: ts.filter(|timestamp| *timestamp >= 0),
        };
        if serde_json::to_vec(&event).map_or(true, |encoded| encoded.len() > MAX_EVENT_BYTES) {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Codex Task native fact exceeded the persisted-event bound",
            ));
        }
        Ok(Some(event))
    };

    // Codex v2 Turn.startedAt/completedAt are Unix seconds. Item lifecycle
    // notifications use the distinct *AtMs fields and need no conversion.
    let turn_at_ms = |seconds: Option<i64>| {
        seconds
            .filter(|seconds| *seconds >= 0)
            .and_then(|seconds| seconds.checked_mul(1_000))
    };

    match method {
        "turn/started" => {
            let notification: NativeTurnStartedNotification =
                serde_json::from_value(params.clone())
                    .map_err(|_| malformed("Codex Task turn/started notification was malformed"))?;
            if !exact(&notification.thread_id, &notification.turn.id) {
                return Ok(None);
            }
            let mut data = json!({
                "turn_id": notification.turn.id,
                "native_status": turn_status(&notification.turn.status),
            });
            let started_at_ms = turn_at_ms(notification.turn.started_at);
            if let Some(started_at) = started_at_ms {
                data["native_at_ms"] = json!(started_at);
            }
            event("turn.started", expected_turn, data, started_at_ms)
        }
        "turn/completed" => {
            let notification: NativeTurnCompletedNotification =
                serde_json::from_value(params.clone()).map_err(|_| {
                    malformed("Codex Task turn/completed notification was malformed")
                })?;
            if !exact(&notification.thread_id, &notification.turn.id) {
                return Ok(None);
            }
            if notification.turn.status == NativeTurnStatus::InProgress {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex Task turn/completed carried a nonterminal status",
                ));
            }
            if state.terminal {
                return Ok(None);
            }
            state.terminal = true;
            let mut data = json!({
                "turn_id": notification.turn.id,
                "status": turn_status(&notification.turn.status),
                "outcome": turn_outcome(&notification.turn.status),
                "native_status": turn_status(&notification.turn.status),
                "active_elapsed_ms": observed_at.and_then(|observed_at| task_active_elapsed_ms(state.started_at, observed_at)),
                "usage": state
                    .turn_usage
                    .as_ref()
                    .filter(|_| !state.usage_incomplete)
                    .and_then(TurnUsageSnapshots::expenditure),
            });
            if state.usage_incomplete {
                data["usage_incomplete"] = json!(true);
            }
            if notification.turn.status == NativeTurnStatus::Failed
                && let Some(error) = notification.turn.error.as_ref()
            {
                let withheld = error.response_withheld_fact();
                if error.is_cyber_policy_refusal() {
                    let (origin, evidence) = failed_turn_origin(Some(error), false);
                    data["origin"] = json!(origin.as_str());
                    data["origin_evidence"] = json!(evidence);
                    attach_native_error(&mut data, Some(error), secrets);
                } else if let Some(fact) = &withheld {
                    crate::native::types::attach_response_withheld_fact(&mut data, fact);
                    data["origin"] = json!("provider");
                    data["origin_evidence"] =
                        json!("Codex confirmed a response withheld for provider authentication");
                } else if error.failure_origin() == eliot_core::FailureOrigin::Provider {
                    data["origin"] = json!("provider");
                    data["origin_evidence"] =
                        json!("CodexErrorInfo reports a structured upstream failure");
                    if error.ambiguous_response_429() {
                        data["native_error"] =
                            json!({"code": eliot_core::CODEX_AMBIGUOUS_RESPONSE_429});
                    }
                }
                let restriction = withheld
                    .map(|_| eliot_core::ProviderRestriction {
                        kind: eliot_core::ProviderRestrictionKind::Auth,
                        retry_after: None,
                        code: Some("provider_response_withheld".to_owned()),
                        http_status: None,
                    })
                    .or_else(|| error.task_provider_restriction());
                if let Some(restriction) = restriction {
                    let value = serde_json::to_value(restriction).map_err(|_| {
                        Error::new(
                            ErrorCode::Internal,
                            "Codex Task provider restriction could not be encoded",
                        )
                    })?;
                    data["provider_restriction"] = value;
                }
            }
            let completed_at_ms = turn_at_ms(notification.turn.completed_at);
            if let Some(completed_at) = completed_at_ms {
                data["native_at_ms"] = json!(completed_at);
            }
            event("turn.completed", expected_turn, data, completed_at_ms)
        }
        "item/started" => {
            let notification: NativeItemStarted = serde_json::from_value(params.clone())
                .map_err(|_| malformed("Codex Task item/started notification was malformed"))?;
            if !exact(&notification.thread_id, &notification.turn_id) {
                return Ok(None);
            }
            let Some((item_id, item_type, _)) = tool_item(&notification.item) else {
                return Ok(None);
            };
            if !state.tools.contains(&item_id) {
                if state.tools.len() >= MAX_ACTIVE_TASK_TOOLS {
                    return Err(Error::new(
                        ErrorCode::Busy,
                        "Too many outstanding native Task tools",
                    ));
                }
                state.tools.insert(item_id.clone());
            }
            let mut data = json!({
                "turn_id": expected_turn,
                "item_id": item_id.clone(),
                "tool": item_type,
            });
            if let Some(started_at) = notification.started_at_ms {
                data["native_at_ms"] = json!(started_at);
            }
            event("tool.started", &item_id, data, notification.started_at_ms)
        }
        "item/completed" => {
            let notification: NativeItemCompletedNotification =
                serde_json::from_value(params.clone()).map_err(|_| {
                    malformed("Codex Task item/completed notification was malformed")
                })?;
            if !exact(&notification.thread_id, &notification.turn_id) {
                return Ok(None);
            }
            let raw_item = params
                .get("item")
                .cloned()
                .ok_or_else(|| malformed("Codex Task item/completed omitted its item"))?;
            let Some((item_id, item_type, native_status)) = tool_item(&raw_item) else {
                return Ok(None);
            };
            state.tools.remove(&item_id);
            let mut data = json!({
                "turn_id": expected_turn,
                "item_id": item_id.clone(),
                "tool": item_type,
                "native_at_ms": notification.completed_at_ms,
            });
            if let Some(status) = native_status {
                data["status"] = Value::String(status);
            }
            if raw_item.get("type").and_then(Value::as_str) == Some("commandExecution")
                && let Some(exit_code) = raw_item.get("exitCode").and_then(Value::as_i64)
            {
                data["exit_code"] = json!(exit_code);
            }
            event(
                "tool.completed",
                &item_id,
                data,
                Some(notification.completed_at_ms),
            )
        }
        "thread/tokenUsage/updated" => {
            let notification: NativeThreadTokenUsageUpdatedNotification =
                serde_json::from_value(params.clone())
                    .map_err(|_| malformed("Codex Task token-usage notification was malformed"))?;
            if !exact(&notification.thread_id, &notification.turn_id) {
                return Ok(None);
            }
            // A later cumulative total cannot recover a missing first-call baseline.
            let changed = !state.usage_incomplete
                && observe_turn_usage(&mut state.turn_usage, &notification.token_usage);
            if state.terminal
                && changed
                && let Some(usage) = state
                    .turn_usage
                    .as_ref()
                    .and_then(TurnUsageSnapshots::expenditure)
            {
                let digest = crate::discovery::fingerprint(json!({"usage": usage}))?;
                return event(
                    "turn.usage",
                    &digest,
                    json!({"turn_id": expected_turn, "usage": usage}),
                    None,
                );
            }
            let mut context = ContextWindowTracker::default();
            let Some(usage) = session_usage_from_token_usage(
                &notification.token_usage,
                None,
                &mut context,
                expected_turn,
            ) else {
                return Ok(None);
            };
            let digest = digest()?;
            event(
                "session.usage",
                &format!("usage-{digest}"),
                json!({"usage": usage, "boundary_turn_id": expected_turn}),
                None,
            )
        }
        "error" => {
            let notification: NativeErrorNotification = serde_json::from_value(params.clone())
                .map_err(|_| malformed("Codex Task error notification was malformed"))?;
            let (Some(thread_id), Some(turn_id), Some(error)) = (
                notification.thread_id.as_deref(),
                notification.turn_id.as_deref(),
                notification.error.as_ref(),
            ) else {
                return Ok(None);
            };
            if !exact(thread_id, turn_id) {
                return Ok(None);
            }
            let restriction = error.provider_restriction();
            let notice = NativeNotice {
                turn_id: expected_turn.to_owned(),
                kind: native_error_notice_kind(error, notification.will_retry == Some(true)),
                provider_kind: restriction.as_ref().map(|r| r.kind),
                // Native prose is deliberately not retained by the Task path.
                message: None,
                truncated: false,
            };
            let mut data = serde_json::to_value(notice).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Codex Task native notice could not be encoded",
                )
            })?;
            // A final request refusal can precede (or outlive) the turn
            // terminal. Leave terminal accounting and hook evidence to Codex.
            if !state.terminal
                && notification.will_retry == Some(false)
                && let Some(restriction) = restriction
            {
                data["will_retry"] = json!(false);
                data["origin"] = json!("provider");
                data["provider_restriction"] = json!(restriction);
            }
            let digest = digest()?;
            event("turn.notice", &format!("error-{digest}"), data, None)
        }
        _ => Ok(None),
    }
}

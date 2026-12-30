use super::*;
use eliot_core::NativeEvent;
use eliot_plugin::peer::task_source::task_active_elapsed_ms;
pub(crate) use eliot_plugin::peer::task_source::{TaskClock, task_clock_now};

#[derive(Default)]
pub(crate) struct TaskFactState {
    usage: Option<TurnUsageSnapshots>,
    pub terminal: bool,
}
impl TaskFactState {
    pub(crate) fn observe(
        &mut self,
        method: &str,
        p: &Value,
        turn: &str,
        started_at: TaskClock,
        secrets: &SecretPolicy,
    ) -> Result<Option<NativeEvent>> {
        use eliot_plugin::session::decode;
        let id = p["turnId"].as_str().or_else(|| p["turn"]["id"].as_str());
        if id != Some(turn) {
            return Ok(None);
        }
        let mut data = json!({"turn_id":turn});
        let mut ts = None;
        let kind = match method {
            "turn/started" => {
                data["native_status"] = p["turn"]["status"].clone();
                ts = p["turn"]["startedAt"]
                    .as_i64()
                    .and_then(|seconds| seconds.checked_mul(1000));
                "turn.started"
            }
            "turn/completed" if !self.terminal => {
                let n: NativeTurnCompletedNotification = decode(p, "Invalid Codex turn")?;
                self.terminal = true;
                let status = turn_status(&n.turn.status);
                ts = n
                    .turn
                    .completed_at
                    .and_then(|seconds| seconds.checked_mul(1000));
                data = json!({"turn_id":turn,"status":status,"native_status":status,"outcome":turn_outcome(&n.turn.status),
                    "active_elapsed_ms":task_clock_now().ok().and_then(|now|task_active_elapsed_ms(started_at,now)),
                    "usage":self.usage.as_ref().and_then(TurnUsageSnapshots::expenditure)});
                if n.turn.status == NativeTurnStatus::Failed
                    && let Some(error) = n.turn.error.as_ref()
                {
                    let withheld = error.response_withheld_fact();
                    let (origin, evidence) = failed_turn_origin(Some(error), withheld.is_some());
                    data["origin"] = json!(origin.as_str());
                    data["origin_evidence"] = json!(evidence);
                    if error.is_cyber_policy_refusal() {
                        attach_native_error(&mut data, Some(error), secrets);
                    }
                    if error.ambiguous_response_429() {
                        data["native_error"] =
                            json!({"code":eliot_core::CODEX_AMBIGUOUS_RESPONSE_429});
                    }
                    if let Some(fact) = withheld {
                        crate::native::types::attach_response_withheld_fact(&mut data, &fact);
                        data["provider_restriction"] = json!(ProviderRestriction {
                            kind: eliot_core::ProviderRestrictionKind::Auth,
                            retry_after: None,
                            code: Some("provider_response_withheld".into()),
                            http_status: None
                        });
                    } else if let Some(restriction) = error.task_provider_restriction() {
                        data["provider_restriction"] = json!(restriction);
                    }
                }
                "turn.completed"
            }
            "thread/tokenUsage/updated" => {
                let report = decode(&p["tokenUsage"], "Invalid Codex usage")?;
                if !observe_turn_usage(&mut self.usage, &report) || !self.terminal {
                    return Ok(None);
                }
                let Some(usage) = self
                    .usage
                    .as_ref()
                    .and_then(TurnUsageSnapshots::expenditure)
                else {
                    return Ok(None);
                };
                data["usage"] = json!(usage);
                "turn.usage"
            }
            "error" if p["error"].is_object() => {
                let error: NativeTurnError = decode(&p["error"], "Invalid Codex error")?;
                let restriction = error.provider_restriction();
                data = eliot_plugin::session::encode_notice(NativeNotice {
                    turn_id: turn.into(),
                    kind: native_error_notice_kind(&error, p["willRetry"] == true),
                    provider_kind: restriction.as_ref().map(|r| r.kind),
                    message: None,
                    truncated: false,
                })?;
                if !self.terminal
                    && p["willRetry"] == false
                    && let Some(restriction) = restriction
                {
                    data["will_retry"] = json!(false);
                    data["origin"] = json!("provider");
                    data["provider_restriction"] = json!(restriction);
                }
                "turn.notice"
            }
            _ => return Ok(None),
        };
        if let Some(at) = ts {
            data["native_at_ms"] = json!(at);
        }
        Ok(Some(NativeEvent {
            kind: kind.into(),
            native_id: ulid::Ulid::generate().to_string(),
            data,
            ts,
        }))
    }
}

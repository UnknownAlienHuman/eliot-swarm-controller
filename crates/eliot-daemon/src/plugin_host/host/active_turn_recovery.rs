use super::PluginHost;
use eliot_core::ErrorCode;
use eliot_core::api::SourceState;
use eliot_core::{Agent, Result, SecretPolicy, TurnOutcome};
use eliot_plugin::sync::LockExt;
use eliot_store::{ActiveTurnRecovery, RecoveredTurn};
use serde_json::{Value, json};
fn can_recover_active_turn(agent: &Agent, sources: &[SourceState]) -> bool {
    // Every native adapter answers an exact-turn agent.snapshot with native
    // turn evidence when it has any; the policy below is harness-neutral.
    agent.active_turn.is_some()
        && sources.iter().any(|source| {
            (source.state == "closed"
                || source.gap_seq.is_some()
                || matches!(source.health.as_str(), "stale" | "error"))
                && source.families.iter().any(|family| {
                    matches!(
                        family.as_str(),
                        "session" | "turn" | "message" | "tool" | "request"
                    )
                })
        })
}

impl PluginHost {
    pub(crate) async fn read_active_turn_recovery(
        &self,
        agent: &Agent,
        sources: &[SourceState],
    ) -> Result<Option<(ActiveTurnRecovery, RecoveredTurn)>> {
        if !can_recover_active_turn(agent, sources) {
            return Ok(None);
        }
        let Some(binding) = self
            .state
            .store
            .read(|store| store.active_turn_recovery(agent))?
        else {
            return Ok(None);
        };
        let Some(command) = binding
            .command_id
            .clone()
            .or_else(|| self.session_start_command(agent))
        else {
            return Ok(Some((binding, RecoveredTurn::Interrupted)));
        };
        let result = self
            .probe_snapshot(agent, Some((&command, &binding.turn_id)))
            .await;
        let outcome = match result {
            Err(error) if error.code == ErrorCode::Busy => return Ok(None),
            Ok(snapshot) => match readback(agent, &command, &binding, &snapshot) {
                Readback::Running => return Ok(None),
                Readback::Terminal(mut data) => {
                    SecretPolicy::new(self.state.secrets.lock_recover().iter())
                        .redact_values(&mut data);
                    RecoveredTurn::Terminal(data)
                }
                Readback::Inconclusive => RecoveredTurn::Interrupted,
            },
            Err(_) => RecoveredTurn::Interrupted,
        };
        Ok(Some((binding, outcome)))
    }
}

enum Readback {
    /// The exact turn is still open: running, or its observed terminal is
    /// still being written by the adapter. Kept for the next sweep.
    Running,
    Terminal(Value),
    Inconclusive,
}

fn readback(
    agent: &Agent,
    snapshot_command: &str,
    binding: &ActiveTurnRecovery,
    snapshot: &Value,
) -> Readback {
    let turn_id = binding.turn_id.as_str();
    let Some(evidence) = snapshot["turn_evidence"].as_str().filter(|value| {
        !value.trim().is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)
    }) else {
        return Readback::Inconclusive;
    };
    if snapshot["agent_id"].as_str() != Some(agent.id.as_str())
        || snapshot["generation"].as_i64() != Some(agent.generation)
        || snapshot["command_id"].as_str() != Some(snapshot_command)
        || agent.native_ref.is_none()
        || snapshot["native_ref"].as_str() != agent.native_ref.as_deref()
        || snapshot["native_scope"].as_str() != agent.native_scope.as_deref()
    {
        return Readback::Inconclusive;
    }
    let turn = &snapshot["last_turn"];
    if turn["turn_id"].as_str() != Some(turn_id)
        || turn["command_id"].as_str() != binding.command_id.as_deref()
    {
        return Readback::Inconclusive;
    }
    // The adapter observed this terminal but its own write of it is still
    // in flight: that write commits it, or its resolution clears the mark
    // for the next sweep.
    if turn["terminal"].as_bool() == Some(true) && turn["write_pending"].as_bool() == Some(true) {
        return Readback::Running;
    }
    let state = snapshot["state"].as_str();
    let turn_status = turn["status"].as_str();
    if matches!(state, Some("busy" | "running" | "waiting"))
        && snapshot["active_turn"].as_str() == Some(turn_id)
        && turn["terminal"].as_bool() == Some(false)
        && matches!(
            turn_status,
            Some("inProgress" | "running" | "busy" | "waiting")
        )
    {
        return Readback::Running;
    }
    // A session may await more native work after this exact turn ended.
    if !matches!(state, Some("idle" | "waiting" | "terminal"))
        || snapshot.get("active_turn") != Some(&Value::Null)
        || turn["terminal"].as_bool() != Some(true)
    {
        return Readback::Inconclusive;
    }
    let (status, outcome) = match turn_status {
        Some("completed") => ("completed", TurnOutcome::Success),
        Some("interrupted") => ("interrupted", TurnOutcome::Interrupted),
        Some("failed") => ("failed", TurnOutcome::Failure),
        _ => return Readback::Inconclusive,
    };
    let mut data = json!({
        "status": status,
        "outcome": outcome,
        "native_status": turn["native_status"].as_str().filter(|status| !status.trim().is_empty()).unwrap_or(status),
        "final_text": turn["final_text"].as_str(),
        "turn_evidence": evidence,
    });
    if outcome == TurnOutcome::Failure
        && let Ok(fact) = serde_json::from_value::<eliot_core::api::ProviderResponseWithheldFact>(
            turn["provider_response_withheld_fact"].clone(),
        )
    {
        data["provider_response_withheld"] = json!(true);
        data["provider_response_withheld_fact"] = json!(fact);
    }
    // The adapter knows why no reply text is presented (it exceeded the event
    // bound, or a normal completion supplied none): the recovered terminal
    // keeps that reason, as the adapter's own write does.
    if let Some(marker @ ("event_budget" | "empty_native_response")) =
        turn["final_text_unavailable"].as_str()
    {
        data["final_text_unavailable"] = json!(marker);
    }
    // The adapter classifies the failed terminal once, so readback carries
    // the same origin as live completion.
    if outcome == TurnOutcome::Failure
        && let Some(origin) = turn["origin"]
            .as_str()
            .and_then(eliot_core::FailureOrigin::parse)
    {
        data["origin"] = json!(origin);
        if let Some(evidence) = turn["origin_evidence"]
            .as_str()
            .filter(|evidence| !evidence.trim().is_empty())
        {
            data["origin_evidence"] = json!(eliot_core::bound_chars(evidence, 512));
        }
    }
    if let Some(message) = turn["native_error"]
        .as_str()
        .or_else(|| turn["native_error"]["message"].as_str())
    {
        data["native_error"] = json!({"message": message});
        if let Some(code) = turn["native_error"]["code"].as_str() {
            data["native_error"]["code"] = json!(code);
        }
    }
    Readback::Terminal(data)
}

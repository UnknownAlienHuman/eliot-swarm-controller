use super::PluginHost;
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::api::SourceState;
use eliot_core::{Agent, Result, SecretPolicy, TurnOutcome};
use eliot_plugin::sync::LockExt;
use eliot_store::{ActiveTurnRecovery, RecoveredTurn};
use serde_json::{Value, json};
use std::{
    collections::{HashSet, VecDeque},
    time::Duration,
};

/// Historical native-turn readbacks already refused as unsupported, by
/// (agent, generation): the stand refusal is stable for the generation,
/// so a retry would only repeat the refused plugin open and its log.
/// Bounded and in-memory only: caching a newer generation drops that
/// agent's older generations, entries past the cap evict oldest-first,
/// and a restart logs each refusal once more.
#[derive(Default)]
pub(super) struct TurnHistoryUnsupported {
    seen: HashSet<(String, i64)>,
    order: VecDeque<(String, i64)>,
}

impl TurnHistoryUnsupported {
    /// Bound on retained refusals; far above one stand's agent generations.
    const CAPACITY: usize = 4_096;

    pub(super) fn contains_key(&self, key: &(String, i64)) -> bool {
        self.seen.contains(key)
    }

    pub(super) fn insert(&mut self, key: (String, i64)) {
        if !self.seen.insert(key.clone()) {
            return;
        }
        // A newer generation supersedes the agent's older refusals.
        self.order.retain(|prior| {
            let superseded = prior.0 == key.0 && prior.1 < key.1;
            if superseded {
                self.seen.remove(prior);
            }
            !superseded
        });
        self.order.push_back(key);
        while self.order.len() > Self::CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
    }
}

const RETRY_DELAYS: [Duration; 4] = [
    Duration::ZERO,
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];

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

/// A `busy` read (the Agent's one snapshot slot or its queue is occupied,
/// possibly by a read waiting on this turn's own terminal write) proves
/// nothing and spends no read: it defers to the next sweep while the turn
/// has committed progress within the attention suspicion window. Past that
/// window a busy read counts like any inconclusive one, so a source that
/// stays busy still settles; its late terminal then resolves the turn.
fn defers_busy_read(progress_basis_at: Option<i64>, suspicion_window: Duration) -> bool {
    let window_ms = i64::try_from(suspicion_window.as_millis()).unwrap_or(i64::MAX);
    progress_basis_at.is_some_and(|at| now_ms().saturating_sub(at) < window_ms)
}

impl PluginHost {
    pub(crate) async fn read_active_turn_recovery(
        &self,
        agent: &Agent,
        sources: &[SourceState],
        progress_basis_at: Option<i64>,
        suspicion_window: Duration,
    ) -> Result<Option<(ActiveTurnRecovery, RecoveredTurn)>> {
        if !can_recover_active_turn(agent, sources) {
            return Ok(None);
        }
        let mut binding = None;
        for delay in RETRY_DELAYS {
            if !delay.is_zero() {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "This bounded wait is owned by the surrounding operation."
                )]
                tokio::time::sleep(delay).await;
            }
            let current = {
                let store = self.state.store.readers().snapshot()?;
                let Some(current) = store.get_agent(&agent.id)? else {
                    return Ok(None);
                };
                if current.generation != agent.generation
                    || current.active_turn != agent.active_turn
                    || current.native_scope != agent.native_scope
                    || current.native_ref != agent.native_ref
                {
                    return Ok(None);
                }
                store.active_turn_recovery(&current)?
            };
            let Some(current) = current else {
                return Ok(None);
            };
            if binding
                .as_ref()
                .is_some_and(|previous| previous != &current)
            {
                // A newer episode gets its own budget on the queued check/sweep.
                return Ok(None);
            }
            let Some(command_id) = current
                .command_id
                .clone()
                .or_else(|| self.session_start_command(agent))
            else {
                binding = Some(current);
                continue;
            };
            let snapshot = self
                .probe_snapshot(agent, Some((&command_id, &current.turn_id)))
                .await;
            match snapshot {
                Ok(snapshot) => {
                    match readback(agent, &command_id, &current, &snapshot) {
                        Readback::Running => return Ok(None),
                        Readback::Terminal(mut terminal) => {
                            let policy =
                                SecretPolicy::new(self.state.secrets.lock_recover().iter());
                            policy.redact_values(&mut terminal);
                            return Ok(Some((current, RecoveredTurn::Terminal(terminal))));
                        }
                        // No terminal can follow a drained exit: settle at once.
                        Readback::Exited => {
                            return Ok(Some((current, RecoveredTurn::NativeExited)));
                        }
                        Readback::Inconclusive => {}
                    }
                }
                Err(error)
                    if error.code == ErrorCode::Busy
                        && defers_busy_read(progress_basis_at, suspicion_window) =>
                {
                    return Ok(None);
                }
                Err(_) => {}
            }
            binding = Some(current);
        }
        Ok(binding.map(|binding| (binding, RecoveredTurn::Inconclusive)))
    }
}

enum Readback {
    /// The exact turn is still open: running, or its observed terminal is
    /// still being written by the adapter. Kept for the next sweep.
    Running,
    Terminal(Value),
    /// The owned native process exited and its drained stream held no
    /// terminal for the exact turn.
    Exited,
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
    if state == Some("lost")
        && snapshot["process_exited"].as_bool() == Some(true)
        && snapshot.get("active_turn") == Some(&Value::Null)
        && turn["terminal"].as_bool() == Some(false)
    {
        return Readback::Exited;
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

use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::time::Instant;

const PROGRESS_PULSE_INTERVAL: Duration = Duration::from_secs(1);
const PROGRESS_PULSE_RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// Best-effort, turn-bound native progress reporting for runtime stall detection.
#[derive(Default)]
pub struct RuntimeProgressPulse {
    state: std::sync::Mutex<PulseState>,
    in_flight: Arc<AtomicBool>,
}

#[derive(Default)]
struct PulseState {
    turn_id: Option<String>,
    last_pulse: Option<Instant>,
}

impl RuntimeProgressPulse {
    /// Queue a nonblocking pulse for an already-correlated native turn.
    /// A later native progress event is the only retry opportunity after failure.
    pub fn pulse(
        &self,
        peer: Option<crate::PeerClient>,
        turn_id: &str,
        credential: &str,
        scope: Option<Value>,
    ) {
        let Some(peer) = peer else {
            return;
        };
        if self.in_flight.load(Ordering::Acquire) {
            return;
        }
        let now = Instant::now();
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let same_turn = state.turn_id.as_deref() == Some(turn_id);
        if same_turn
            && state
                .last_pulse
                .is_some_and(|last| now.duration_since(last) < PROGRESS_PULSE_INTERVAL)
        {
            return;
        }
        state.turn_id = Some(turn_id.to_owned());
        state.last_pulse = Some(now);
        drop(state);
        if self
            .in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let in_flight = Arc::clone(&self.in_flight);
        let mut params = json!({"turn_id": turn_id, "credential": credential});
        if let Some(scope) = scope {
            params["scope"] = scope;
        }
        tokio::spawn(async move {
            let _ = peer
                .call(
                    "runtime.progress",
                    params,
                    Instant::now() + PROGRESS_PULSE_RPC_TIMEOUT,
                )
                .await;
            in_flight.store(false, Ordering::Release);
        });
    }
}

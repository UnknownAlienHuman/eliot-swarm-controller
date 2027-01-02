//! Stream state for Agent detail.
use crate::AgentState;

/// Project the current stream gate without changing native turn state: an
/// idle Agent whose harness closes input on stream failure reads as waiting
/// while its input stands refused.
pub fn input_state(
    state: AgentState,
    stream_failure_closes_input: bool,
    stream_refused: bool,
) -> AgentState {
    if state == AgentState::Idle && stream_failure_closes_input && stream_refused {
        AgentState::Waiting
    } else {
        state
    }
}

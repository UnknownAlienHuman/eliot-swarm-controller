//! Restart continuation note: the framed Swarm note that opens the resumed
//! session of an Agent whose turn a daemon restart interrupted. The
//! interrupted turn is named, never replayed.

/// Principal carried by the restart continuation note. It renders as the
/// `Swarm` sender in [`crate::swarm_note`], beside the background-wake
/// principal.
pub const RESTART_PRINCIPAL: &str = "swarm_note:daemon_restart";
pub const CONTINUE_FROM_STOP_ARG: &str = "continue_from_stop";
pub const UPDATE_STOP_PREPARATION_ARG: &str = "update_stop_preparation";

pub const UPDATE_STOP_RESUME_ARG: &str = "update_stop_resume";

/// Format the body of the Swarm note delivered as the first input of a
/// resume admitted for a restart-interrupted generation. `turn_id` names the
/// interrupted turn when the `agent.lost` event retained one; without it the
/// note stays generic. The body carries only Store facts (Agent, generation,
/// turn), never harness transcript text.
pub fn format_restart_interrupted_turn_note_body(
    agent: &str,
    generation: i64,
    turn_id: Option<&str>,
) -> String {
    let interruption = match turn_id {
        Some(turn) => format!("turn {turn} of generation {generation}"),
        None => format!("generation {generation} before its turn was tracked"),
    };
    format!(
        "A daemon restart interrupted {agent} during {interruption}. \
         Check git status, git log and the task card before continuing from the files. \
         Do not repeat work that already took effect."
    )
}

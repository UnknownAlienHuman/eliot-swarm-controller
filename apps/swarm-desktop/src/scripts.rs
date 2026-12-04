//! Shared command-state predicate used by the ordinary chat UI.

use eliot_core::CommandState;

/// True once a command can no longer change.
pub fn is_terminal(state: CommandState) -> bool {
    matches!(
        state,
        CommandState::Applied
            | CommandState::Rejected
            | CommandState::Failed
            | CommandState::Unknown
            | CommandState::Cancelled
    )
}

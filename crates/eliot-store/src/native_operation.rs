use super::*;

/// Transaction-local view over an Agent command's original receipt slot.
pub(super) enum NativeOperation<'a> {
    Agent(&'a str, CommandState, Option<&'a str>, Option<i64>),
}

impl<'a> NativeOperation<'a> {
    pub(super) fn agent(command: &'a Command) -> Self {
        Self::Agent(&command.id, command.state, command.turn_id.as_deref(), None)
    }

    pub(super) fn receipt(&self) -> (Option<CommandState>, Option<&'a str>) {
        match self {
            Self::Agent(_, state, turn, _) => (Some(*state), *turn),
        }
    }

    /// Only a fresh transition authorizes I/O. A late receipt is admissible
    /// from both sending and unknown, never from a proved absent operation.
    pub(super) fn advance(
        &self,
        tx: &Transaction<'_>,
        next: CommandState,
        turn: Option<&str>,
        outcome: Option<&Value>,
        now: i64,
    ) -> Result<bool> {
        use CommandState::*;
        let (Some(prior), bound) = self.receipt() else {
            return Ok(false);
        };
        if prior == next
            || !core::command_transition_allowed(prior, next)
            || (next == Applied && bound.is_some())
        {
            return Ok(false);
        }
        match self {
            Self::Agent(id, _, _, generation) => {
                if let Some(turn) = turn {
                    db!(set_command_turn_id(tx, turn, id));
                }
                write_command_state(tx, id, next, outcome, *generation, now)?;
                provider_holds::command_terminal_tx(tx, id, prior, next, now)?;
            }
        }
        Ok(true)
    }
}

impl Store {
    /// Missing and already uncertain commands need no second settlement.
    pub fn agent_send_ack_unbound(&self, id: &str, turn: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        let Some(command) = load_command(&self.connection, id)? else {
            return Ok(false);
        };
        Ok(match NativeOperation::agent(&command).receipt() {
            (Some(CommandState::Applied), Some(bound)) => bound != turn,
            (Some(CommandState::Unknown), _) => false,
            _ => true,
        })
    }
}

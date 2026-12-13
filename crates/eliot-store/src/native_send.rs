use super::*;

/// Transaction-local view over the original receipt slots. The command or
/// Attempt has already passed its generation/revision and admission gates.
/// Neither scope gets a shadow row, including when settling an old unknown.
pub(super) enum NativeSend<'a> {
    Agent(&'a str, CommandState, Option<&'a str>),
    Task(&'a TaskRuntimeIntent, &'a str),
}

impl<'a> NativeSend<'a> {
    pub(super) fn agent(command: &'a Command) -> Self {
        Self::Agent(&command.id, command.state, command.turn_id.as_deref())
    }

    pub(super) fn receipt(&self) -> (Option<CommandState>, Option<&'a str>) {
        use CommandState::*;
        match self {
            Self::Agent(_, state, turn) => (Some(*state), *turn),
            Self::Task(i, id) => {
                let same = i.initial_turn_op_id.as_deref() == Some(*id);
                let revision = i.intent_kind == TaskIntentKind::RevisionChanged;
                let state = match i.initial_turn_state {
                    None if i.initial_turn_op_id.is_none() => Accepted,
                    Some(TaskDispatchState::ConfirmedAbsent) => Accepted,
                    Some(TaskDispatchState::Applied) if !same && revision => Accepted,
                    Some(TaskDispatchState::Applied) if same => Applied,
                    Some(TaskDispatchState::Sending) if same => Dispatched,
                    Some(TaskDispatchState::Unknown) if same => Unknown,
                    _ => return (None, None),
                };
                (Some(state), i.turn_id.as_deref())
            }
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
            || (next == Applied && (bound.is_some() || turn.is_none()))
        {
            return Ok(false);
        }
        match self {
            Self::Agent(id, _, _) => {
                if let Some(turn) = turn {
                    db!(set_command_turn_id(tx, turn, id));
                }
                write_command_state(tx, id, next, outcome, None, now)?;
                provider_holds::command_terminal_tx(tx, id, prior, next, now)?;
            }
            Self::Task(i, id) => {
                let state = match next {
                    Dispatched => "sending",
                    Unknown => "unknown",
                    Rejected if matches!(prior, Dispatched | Unknown) => "confirmed_absent",
                    Applied => "applied",
                    _ => return Ok(false),
                };
                return i.write_send_receipt(tx, id, state, turn, now);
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
        Ok(match NativeSend::agent(&command).receipt() {
            (Some(CommandState::Applied), Some(bound)) => bound != turn,
            (Some(CommandState::Unknown), _) => false,
            _ => true,
        })
    }
}

impl TaskRuntimeIntent {
    /// A confirmed Runtime is not a receipt for its first business input.
    pub fn retained_initial_turn(&self) -> Result<Option<&str>> {
        let id = self.initial_turn_op_id.as_deref().unwrap_or_default();
        match NativeSend::Task(self, id).receipt() {
            (Some(CommandState::Applied), Some(turn))
                if !turn.trim().is_empty() && !id.is_empty() =>
            {
                Ok(Some(turn))
            }
            (Some(CommandState::Accepted), _) => Ok(None),
            _ => Err(Error::new(
                ErrorCode::Unknown,
                "Task input has no resolved turn receipt",
            )),
        }
    }
}

// The first input can lose its ACK while its original start source is still open.
pub(super) fn settle_first_terminal(
    tx: &Transaction<'_>,
    runtime: &core::CommandScope,
    turn_id: &str,
    now: i64,
) -> Result<Vec<Event>> {
    if let Some(op) = db!(tx
        .query_row(
            "SELECT c.turn_start_op_id FROM task_attempt_custody c
         JOIN task_runtime_intents i USING(task_id,gen,attempt_id)
         WHERE i.op_id=?1 AND i.kind='start' AND i.state IN ('sending','unknown')
           AND c.turn_start_state IN ('sending','unknown') AND c.turn_id IS NULL
           AND instr(c.turn_start_op_id,'task-turn-')<>1",
            [&runtime.op_id],
            |row| row.get::<_, String>(0)
        )
        .optional())
        && task_attempts::task_source_runtime_on(tx, runtime)?.as_ref() == Some(runtime)
    {
        let stop = Ulid::generate().to_string();
        return Ok(Store::record_task_turn_tx(tx, runtime, &op, turn_id, &stop, now)?.events);
    }
    Ok(Vec::new())
}

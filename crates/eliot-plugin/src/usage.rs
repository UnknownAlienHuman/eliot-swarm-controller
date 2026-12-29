//! First-call accounting for native turn projections.

use eliot_core::TurnUsage;

/// The first eligible call may itself lack usable counters. Later calls
/// must not fill that gap.
#[derive(Default)]
pub struct FirstCallUsage {
    input_tokens: Option<Option<i64>>,
    early: Vec<(String, Option<i64>)>,
    early_overflowed: bool,
}

impl FirstCallUsage {
    pub fn observe(&mut self, response: bool, input_tokens: Option<i64>) {
        if response {
            self.input_tokens.get_or_insert(input_tokens);
        }
    }

    /// An event stream can run ahead of the IPC reply that binds a turn.
    /// Retain early counters by exact ID without delaying session usage.
    pub fn observe_for_turn(
        &mut self,
        active_turn: Option<&str>,
        turn_id: &str,
        response: bool,
        input_tokens: Option<i64>,
    ) {
        if !response {
            return;
        }
        match active_turn {
            Some(active) if active == turn_id => self.observe(true, input_tokens),
            Some(_) => {}
            None => {
                if self.early.iter().any(|(known, _)| known == turn_id) {
                    return;
                }
                if self.early.len() == 8 || turn_id.len() > 512 {
                    self.early_overflowed = true;
                } else {
                    self.early.push((turn_id.to_owned(), input_tokens));
                }
            }
        }
    }

    pub fn associate_turn(&mut self, turn_id: &str) {
        self.input_tokens = self
            .early
            .drain(..)
            .find_map(|(known, input)| (known == turn_id).then_some(input))
            .or_else(|| self.early_overflowed.then_some(None));
        self.early_overflowed = false;
    }

    pub fn finish(&mut self, scope: &str, usage: Option<TurnUsage>) -> Option<TurnUsage> {
        with_first_call(scope, usage, self.input_tokens.take().flatten())
    }
}

/// Count fresh and cached input on the common accounting basis. Some
/// terminals carry aggregate counters only; those callers do not use this.
pub fn call_input_tokens(
    harness: &str,
    input: Option<i64>,
    cache_read: Option<i64>,
    cache_write: Option<i64>,
) -> Option<i64> {
    let input = input.filter(|tokens| *tokens >= 0)?;
    if harness == "codex" {
        return Some(input);
    }
    let cached = cache_read.filter(|tokens| *tokens >= 0)?;
    let written = cache_write.filter(|tokens| *tokens >= 0)?;
    let counters = TurnUsage {
        input_tokens: Some(input),
        cache_read_tokens: Some(cached),
        cache_write_tokens: Some(written),
        ..TurnUsage::default()
    };
    counters
        .normalized(harness)
        .input_tokens?
        .checked_add(cached)
}

fn with_first_call(
    scope: &str,
    mut usage: Option<TurnUsage>,
    input_tokens: Option<i64>,
) -> Option<TurnUsage> {
    if let Some(input) = input_tokens {
        usage
            .get_or_insert_with(|| TurnUsage {
                scope: Some(scope.to_owned()),
                ..TurnUsage::default()
            })
            .first_call_input_tokens = Some(input);
    }
    usage
}

//! Turn and session usage accounting.

use crate::{Error, ErrorCode, Result, api};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Native token usage attributed to one terminal turn. Every member is
/// nullable: absent native data stays null, never zero. `scope` names the
/// native attribution (`message` for the final assistant message of the
/// bound turn, `main_loop_turn` for one turn's main-loop-only usage,
/// `turn` for one turn's aggregate or per-turn-delta usage); unknown fields
/// are ignored so harnesses decode forward. Context occupancy/capacity and
/// cumulative session cost are session-scoped facts, never turn expenditure:
/// they are not represented here. The Store projects adapter counters into
/// the shared accounting basis when serving usage reads.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TurnUsage {
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub message_id: Option<String>,
    #[serde(default)]
    pub input_tokens: Option<i64>,
    #[serde(default)]
    pub output_tokens: Option<i64>,
    #[serde(default)]
    pub reasoning_tokens: Option<i64>,
    #[serde(default)]
    pub thinking_tokens: Option<i64>,
    #[serde(default)]
    pub cache_read_tokens: Option<i64>,
    #[serde(default)]
    pub cache_write_tokens: Option<i64>,
    #[serde(default)]
    pub total_tokens: Option<i64>,
    /// Input of the first measured model call, including cache reads and
    /// writes counted once. Session and whole-turn totals cannot fill it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_call_input_tokens: Option<i64>,
    /// A provider-reported charge for this exact turn in its original unit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_cost: Option<SessionCost>,
}

impl TurnUsage {
    /// Add a later report for the same native turn. Only replace token
    /// counters when both reports describe the same attribution scope.
    pub fn merge_late(&mut self, late: Self) {
        if self.scope.is_none() || late.scope.is_none() || self.scope == late.scope {
            self.scope = late.scope.or(self.scope.take());
            self.message_id = late.message_id.or(self.message_id.take());
            self.input_tokens = late.input_tokens.or(self.input_tokens);
            self.output_tokens = late.output_tokens.or(self.output_tokens);
            self.reasoning_tokens = late.reasoning_tokens.or(self.reasoning_tokens);
            self.thinking_tokens = late.thinking_tokens.or(self.thinking_tokens);
            self.cache_read_tokens = late.cache_read_tokens.or(self.cache_read_tokens);
            self.cache_write_tokens = late.cache_write_tokens.or(self.cache_write_tokens);
            self.total_tokens = late.total_tokens.or(self.total_tokens);
            self.first_call_input_tokens = late
                .first_call_input_tokens
                .or(self.first_call_input_tokens);
        }
        self.provider_cost = late.provider_cost.or(self.provider_cost.take());
    }

    /// Project the retained vendor counters onto uncached input, cached
    /// input, and output. Native totals can include overlapping categories.
    pub fn normalized(mut self, harness: &str) -> Self {
        let capabilities = api::HarnessCapabilities::of(harness);
        self.first_call_input_tokens = self.first_call_input_tokens.filter(|n| *n >= 0);
        self.input_tokens = uncached_input(
            capabilities.input_token_accounting,
            self.input_tokens,
            self.cache_read_tokens,
            self.cache_write_tokens,
        );
        if capabilities.output_excludes_reasoning {
            self.output_tokens = self
                .output_tokens
                .zip(self.reasoning_tokens)
                .and_then(|(visible, reasoning)| visible.checked_add(reasoning));
        }
        self.reasoning_tokens = self.reasoning_tokens.or(self.thinking_tokens);
        self.total_tokens = self
            .input_tokens
            .zip(self.cache_read_tokens)
            .zip(self.output_tokens)
            .and_then(|((input, cached), output)| input.checked_add(cached)?.checked_add(output));
        self
    }

    pub fn reported_total(&self) -> Option<i64> {
        reported_token_total(
            self.input_tokens,
            self.cache_read_tokens,
            self.output_tokens,
        )
    }

    /// Construct usage from translated native counters, preserving absence
    /// and reporting a usage record only when at least one counter is known.
    pub fn from_native(scope: &str, mut counters: Self) -> Option<Self> {
        let fields = [
            &mut counters.input_tokens,
            &mut counters.output_tokens,
            &mut counters.reasoning_tokens,
            &mut counters.thinking_tokens,
            &mut counters.cache_read_tokens,
            &mut counters.cache_write_tokens,
            &mut counters.total_tokens,
        ];
        let mut observed = false;
        for counter in fields {
            *counter = counter.filter(|value| *value >= 0);
            observed |= counter.is_some();
        }
        if observed {
            counters.scope = Some(scope.to_owned());
            Some(counters)
        } else {
            None
        }
    }

    /// Sum each native counter only when every observation supplied it.
    /// The caller selects and deduplicates the observations for the turn.
    pub fn sum_native(scope: &str, counters: impl IntoIterator<Item = Self>) -> Option<Self> {
        fn add(left: Option<i64>, right: Option<i64>) -> Option<i64> {
            let (left, right) = left.zip(right)?;
            if left < 0 || right < 0 {
                return None;
            }
            left.checked_add(right)
        }
        let totals = counters.into_iter().reduce(|left, right| Self {
            input_tokens: add(left.input_tokens, right.input_tokens),
            output_tokens: add(left.output_tokens, right.output_tokens),
            reasoning_tokens: add(left.reasoning_tokens, right.reasoning_tokens),
            thinking_tokens: add(left.thinking_tokens, right.thinking_tokens),
            cache_read_tokens: add(left.cache_read_tokens, right.cache_read_tokens),
            cache_write_tokens: add(left.cache_write_tokens, right.cache_write_tokens),
            total_tokens: add(left.total_tokens, right.total_tokens),
            ..Self::default()
        })?;
        Self::from_native(scope, totals)
    }
}

/// Subtotal of the reported disjoint counters. Callers retain coverage
/// independently so missing components cannot read as a complete count.
pub fn reported_token_total(
    input: Option<i64>,
    cached: Option<i64>,
    output: Option<i64>,
) -> Option<i64> {
    [input, cached, output]
        .into_iter()
        .flatten()
        .reduce(i64::saturating_add)
}

fn uncached_input(
    accounting: api::InputTokenAccounting,
    input: Option<i64>,
    cached: Option<i64>,
    written: Option<i64>,
) -> Option<i64> {
    let input = input?;
    match accounting {
        api::InputTokenAccounting::IncludesCacheReads => subtract_cached_input(input, cached),
        // Cache creation spends fresh input tokens that can serve future cache hits.
        api::InputTokenAccounting::ExcludesCacheWrites => input.checked_add(written?),
        api::InputTokenAccounting::Uncached => Some(input),
    }
}

fn subtract_cached_input(input: i64, cached: Option<i64>) -> Option<i64> {
    input.checked_sub(cached?).filter(|input| *input >= 0)
}

pub fn usage_counter(value: Option<&Value>) -> Option<i64> {
    value.and_then(Value::as_i64).filter(|count| *count >= 0)
}

/// Session-scoped usage snapshot for one Agent generation. Every member is
/// nullable: absent native data stays null, never zero. The per-call context
/// count (`context_used_tokens`), optional capacity (`context_window_tokens`)
/// and cumulative session cost are never turn
/// expenditure: they are not represented in [`TurnUsage`], never fill its
/// counters, and compaction can reduce context use. A native per-call context
/// count can be valid without a known capacity; ratio checks require both.
/// `cumulative_tokens` carries only input/output/cache
/// counters where the native signal supplies them (never derived totals);
/// `cumulative_cost.amount` is the verbatim native amount with `unit` the
/// verbatim native unit (for example `usd_estimate` for an estimated USD
/// total), never converted and never assumed to be money. `source` names the
/// adapter and native signal (for example `codex:thread/tokenUsage/updated`);
/// `observed_at` is native epoch milliseconds.
/// Unknown fields are ignored so harnesses decode forward.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SessionUsage {
    #[serde(default)]
    pub context_used_tokens: Option<i64>,
    #[serde(default)]
    pub context_window_tokens: Option<i64>,
    #[serde(default)]
    pub cumulative_tokens: Option<SessionTokenTotals>,
    #[serde(default)]
    pub cumulative_cost: Option<SessionCost>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub observed_at: Option<i64>,
}

/// Cumulative input/output/cache counters inside [`SessionUsage`]. Only
/// counters the native signal actually supplies are present; missing members
/// stay null, never zero, and no total is ever derived.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionTokenTotals {
    #[serde(default)]
    pub input_tokens: Option<i64>,
    #[serde(default)]
    pub output_tokens: Option<i64>,
    #[serde(default)]
    pub cache_read_tokens: Option<i64>,
    #[serde(default)]
    pub cache_write_tokens: Option<i64>,
}

/// Cumulative session cost inside [`SessionUsage`]. `amount` is the verbatim
/// native amount and `unit` the verbatim native unit (for example
/// `usd_estimate` for an estimated USD total): never converted, and a unit
/// that is not a currency never reads as money.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionCost {
    #[serde(default)]
    pub amount: Option<f64>,
    #[serde(default)]
    pub unit: Option<String>,
}

/// Retain a native context window for the same turn or a later turn on the
/// same known model. The adapter supplies exact native bindings and counters.
#[derive(Default)]
pub struct ContextWindowTracker {
    turn_model: Option<(String, String)>,
    window: Option<ObservedContextWindow>,
}

struct ObservedContextWindow {
    turn_id: String,
    model: Option<String>,
    tokens: i64,
}

impl ContextWindowTracker {
    pub fn associate_turn(&mut self, turn_id: &str, model: Option<&str>) {
        if let Some(window) = &mut self.window
            && window.turn_id == turn_id
        {
            window.model = model.map(str::to_owned);
        }
        self.turn_model = model.map(|model| (turn_id.to_owned(), model.to_owned()));
    }

    pub fn observe(
        &mut self,
        usage: &mut SessionUsage,
        turn_id: &str,
        has_response: bool,
        used: Option<i64>,
        capacity: Option<i64>,
    ) -> bool {
        let model = self
            .turn_model
            .as_ref()
            .filter(|(turn, _)| turn == turn_id)
            .map(|(_, model)| model.as_str());
        let cached = self
            .window
            .as_ref()
            .filter(|window| {
                window.turn_id == turn_id || (model.is_some() && model == window.model.as_deref())
            })
            .map(|window| window.tokens);
        let prior = (usage.context_used_tokens, usage.context_window_tokens);
        if has_response {
            usage.context_used_tokens = used;
            usage.context_window_tokens = capacity.or(cached);
        } else if let Some(window) = capacity
            && (cached.is_none() || usage.context_window_tokens != Some(window))
        {
            // A capacity-only observation cannot carry old occupancy onto a new window.
            usage.context_used_tokens = None;
            usage.context_window_tokens = Some(window);
        }
        usage.retain_valid_context();
        if let Some(tokens) = capacity {
            self.window = (tokens > 0).then(|| ObservedContextWindow {
                turn_id: turn_id.to_owned(),
                model: model.map(str::to_owned),
                tokens,
            });
        }
        prior != (usage.context_used_tokens, usage.context_window_tokens)
    }
}

impl SessionUsage {
    /// A measured occupancy remains valid when the window is absent.
    pub fn valid_context_used_tokens(&self) -> Option<i64> {
        self.context_used_tokens.filter(|used| {
            *used >= 0
                && self
                    .context_window_tokens
                    .is_none_or(|window| window > 0 && *used <= window)
        })
    }

    /// Returns an observed occupancy and its compatible context window.
    pub fn context_tokens(&self) -> Option<(i64, i64)> {
        self.valid_context_used_tokens()
            .zip(self.context_window_tokens)
    }

    pub fn retain_valid_context(&mut self) {
        self.context_used_tokens = self.valid_context_used_tokens();
        self.context_window_tokens = self.context_window_tokens.filter(|window| *window > 0);
    }

    pub fn normalized(mut self, harness: &str) -> Self {
        self.retain_valid_context();
        if let Some(tokens) = &mut self.cumulative_tokens {
            let capabilities = api::HarnessCapabilities::of(harness);
            tokens.input_tokens = if capabilities.session_input_includes_cache_reads {
                tokens
                    .input_tokens
                    .and_then(|prompt| subtract_cached_input(prompt, tokens.cache_read_tokens))
            } else {
                uncached_input(
                    capabilities.input_token_accounting,
                    tokens.input_tokens,
                    tokens.cache_read_tokens,
                    tokens.cache_write_tokens,
                )
            };
        }
        self
    }

    /// Validate one decoded session snapshot at its owning boundary. Absent
    /// members stay null; present counters must be nonnegative, the cost
    /// amount must be finite and nonnegative, and present text must be
    /// non-empty. Wrong types are rejected by deserialization before this.
    pub fn validate(&self) -> Result<()> {
        let counter = |name: &str, value: Option<i64>| {
            if value.is_some_and(|value| value < 0) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("session usage field {name} must be nonnegative"),
                ));
            }
            Ok(())
        };
        counter("context_used_tokens", self.context_used_tokens)?;
        counter("context_window_tokens", self.context_window_tokens)?;
        if let Some(tokens) = &self.cumulative_tokens {
            counter("cumulative_tokens.input_tokens", tokens.input_tokens)?;
            counter("cumulative_tokens.output_tokens", tokens.output_tokens)?;
            counter(
                "cumulative_tokens.cache_read_tokens",
                tokens.cache_read_tokens,
            )?;
            counter(
                "cumulative_tokens.cache_write_tokens",
                tokens.cache_write_tokens,
            )?;
        }
        if let Some(cost) = &self.cumulative_cost {
            if let Some(amount) = cost.amount
                && !(amount.is_finite() && amount >= 0.0)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "session usage field cumulative_cost.amount must be a finite nonnegative number",
                ));
            }
            if let Some(unit) = &cost.unit
                && unit.trim().is_empty()
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "session usage field cumulative_cost.unit must be a non-empty string",
                ));
            }
        }
        if let Some(source) = &self.source
            && source.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "session usage field source must be a non-empty string",
            ));
        }
        counter("observed_at", self.observed_at)?;
        Ok(())
    }
}

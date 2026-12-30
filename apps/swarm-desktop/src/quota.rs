//! Quota windows from `harness.quota` for the Usage page's rings and the
//! composer's usage indicator. `details` is provider-verbatim, so windows
//! are found by shape, at most three levels deep:
//!
//! * Codex `rateLimits.primary/secondary`
//!   (`usedPercent`, `windowDurationMins`, `resetsAt` seconds or
//!   `resetsAtMs`), as `plugins/codex/src/discovery.rs`
//!   `project_rate_limits` projects them;
//! * the Anthropic OAuth usage buckets k92 reads for Claude Code
//!   (`five_hour`, `seven_day`, model-scoped `seven_day_<model>`:
//!   `utilization` percent, `resets_at` RFC 3339; OpenCodex
//!   `vendor-probes-oauth.ts` as the pattern);
//! * Google-style model buckets (`remainingFraction`, `resetTime`) and
//!   `windows: [{label|model, usedPercent, …}]` lists.
//!
//! A window's duration comes from `windowDurationMins` or its key
//! (`five_hour`, `seven_day*`, `weekly`); its name from `label` (Claude
//! Code and Antigravity name their windows: "Weekly", "Fable weekly") or
//! else its duration; a model scope from `model`, `modelId` or a
//! `seven_day_<model>` key. A harness whose read is not `supported` has no
//! windows. Each window reads as a person says it: "This week", "43% left,
//! resets Sunday 19:00".

use eliot_core::api::HarnessQuotaResponse;
use eliot_core::api::harness::HARNESS_QUOTA_SUPPORTED;
use serde_json::Value;

const WEEK_MINS: i64 = 7 * 24 * 60;
const DAY_MINS: i64 = 24 * 60;

/// One quota window: what it is, the share remaining and when it resets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Window {
    /// Its name: "Weekly", "5-hour", "Fable weekly", "Weekly · Opus".
    pub label: String,
    /// Percent remaining, 0–100.
    pub remaining: i64,
    pub resets_at_ms: Option<i64>,
    duration_mins: Option<i64>,
    /// The model (group) the window limits, when it is model-scoped.
    pub model: Option<String>,
    /// Limits part of the account (a model scope, or a named window that
    /// is not the plain duration): listed after the account-wide ones.
    scoped: bool,
}

impl Window {
    /// What the limit counts, for a person: "This week", "5 hours",
    /// "Gemini, this week".
    pub fn name(&self) -> String {
        let period = match self.duration_mins {
            Some(WEEK_MINS) => "This week".to_owned(),
            Some(DAY_MINS) => "Today".to_owned(),
            Some(mins) if mins > 0 && mins % DAY_MINS == 0 => format!("{} days", mins / DAY_MINS),
            Some(mins) if mins > 0 && mins % 60 == 0 => format!("{} hours", mins / 60),
            Some(mins) if mins > 0 => format!("{mins} minutes"),
            _ => "Next hours".to_owned(),
        };
        let whose = self.model.clone().unwrap_or_else(|| {
            self.label
                .split(' ')
                .filter(|word| {
                    let word = word.to_lowercase();
                    ![
                        "weekly",
                        "daily",
                        "monthly",
                        "limit",
                        "usage",
                        "short-window",
                    ]
                    .contains(&word.as_str())
                        && !word.starts_with(|c: char| c.is_ascii_digit())
                })
                .collect::<Vec<_>>()
                .join(" ")
        });
        if whose.is_empty() {
            period
        } else {
            format!("{}, {}", sentence(&whose), lower_first(&period))
        }
    }

    /// "43% left, resets Sunday 19:00".
    pub fn left(&self, now_ms: i64) -> String {
        let left = format!("{}% left", self.remaining);
        let zoned = |at| crate::monitor::local_zoned(at);
        let (Some(at), Some(now)) = (self.resets_at_ms.and_then(zoned), zoned(now_ms)) else {
            return left;
        };
        let days = at.date().duration_since(now.date()).as_secs() / 86_400;
        let when = at.strftime(match days {
            0 => "at %H:%M",
            1..=6 => "%A %H:%M",
            _ => "%-d %B %H:%M",
        });
        format!("{left}, resets {when}")
    }
}

/// A phrase as a sentence start: "resets in 5 days" → "Resets in 5 days".
pub fn sentence(phrase: &str) -> String {
    let mut chars = phrase.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

fn lower_first(word: &str) -> String {
    let mut chars = word.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_lowercase().chain(chars).collect()
    })
}

/// The account plan a read names ("Pro" from Codex `rateLimits.planType`
/// `pro`), for the usage popover's source line.
pub fn plan(reply: &HarnessQuotaResponse) -> Option<String> {
    if reply.status != HARNESS_QUOTA_SUPPORTED {
        return None;
    }
    let details = reply.details.as_ref()?;
    if reply.harness == "muse" {
        return details.get("tier")?.as_str().map(str::to_owned);
    }
    let plan = details.pointer("/rateLimits/planType")?.as_str()?.trim();
    if plan == "prolite" {
        return Some("Pro Lite".to_owned());
    }
    (!plan.is_empty() && plan != "unknown").then(|| sentence(&plan.replace(['_', '-'], " ")))
}

/// The read was tried and failed, unlike one the maker does not offer.
pub fn failed(reply: &HarnessQuotaResponse) -> bool {
    let details = reply.details.as_ref();
    details
        .and_then(|details| details.get("state"))
        .and_then(Value::as_str)
        == Some("error")
}

/// "as of 14:05" (local time) for a Muse subscription allowance observation.
pub fn observed_note(reply: &HarnessQuotaResponse) -> Option<String> {
    if reply.harness != "muse" || reply.details.as_ref()?.get("observedAtMs").is_none() {
        return None;
    }
    crate::monitor::local_zoned(reply.fetched_at_ms)
        .map(|at| format!("as of {}", at.strftime("%H:%M")))
}

/// The windows of a supported quota read: account-wide first, longest
/// first (weekly, then the 5-hour window, as Antigravity shows them), then
/// the model-scoped ones.
pub fn windows(reply: &HarnessQuotaResponse) -> Vec<Window> {
    if reply.status != HARNESS_QUOTA_SUPPORTED {
        return Vec::new();
    }
    let Some(details) = reply.details.as_ref() else {
        return Vec::new();
    };
    let mut found = Vec::new();
    scan(details, "", 0, &mut found);
    // Codex reports its windows twice (`rateLimits` and
    // `rateLimitsByLimitId.<id>`): one row per distinct window.
    let mut seen = std::collections::HashSet::new();
    found.retain(|window| {
        seen.insert((window.label.clone(), window.remaining, window.resets_at_ms))
    });
    found.sort_by_key(|window| {
        (
            window.scoped,
            std::cmp::Reverse(window.duration_mins.unwrap_or(0)),
        )
    });
    found.truncate(MAX_WINDOWS);
    found
}

/// The tightest window (least remaining) of a read, for the composer.
pub fn tightest(reply: &HarnessQuotaResponse) -> Option<Window> {
    windows(reply)
        .into_iter()
        .min_by_key(|window| window.remaining)
}

/// Most windows one read shows.
const MAX_WINDOWS: usize = 16;

fn scan(value: &Value, key: &str, depth: usize, out: &mut Vec<Window>) {
    if depth > 3 || out.len() >= MAX_WINDOWS {
        return;
    }
    match value {
        Value::Object(map) => {
            if let Some(window) = window(value, key) {
                out.push(window);
                return;
            }
            for (child_key, child) in map {
                scan(child, child_key, depth + 1, out);
            }
        }
        Value::Array(items) => {
            for item in items.iter().take(MAX_WINDOWS) {
                scan(item, key, depth + 1, out);
            }
        }
        _ => {}
    }
}

/// One window object, by shape (see the module docs); `key` is the field
/// it was found under.
fn window(value: &Value, key: &str) -> Option<Window> {
    let number = |name: &str| value.get(name).and_then(Value::as_f64);
    let used = number("usedPercent")
        .or_else(|| number("utilization"))
        .or_else(|| number("remainingFraction").map(|left| 100.0 - left * 100.0))
        .or_else(|| number("remainingPercent").map(|left| 100.0 - left))?;
    let duration_mins = value
        .get("windowDurationMins")
        .and_then(Value::as_i64)
        .or_else(|| key_duration(key));
    let resets_at_ms = [
        "resetsAtMs",
        "resetsAt",
        "resets_at",
        "resetTime",
        "reset_time",
    ]
    .iter()
    .find_map(|name| value.get(*name).and_then(timestamp_ms));
    let model = ["model", "modelId"]
        .iter()
        .find_map(|name| value.get(*name).and_then(Value::as_str))
        .map(str::to_owned)
        .or_else(|| key.strip_prefix("seven_day_").map(model_name));
    let plain = label(duration_mins);
    let named = value
        .get("label")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty());
    let mut label = named.map_or_else(|| plain.clone(), str::to_owned);
    if let Some(model) = &model {
        label = format!("{label} · {model}");
    }
    Some(Window {
        scoped: model.is_some() || !label.eq_ignore_ascii_case(&plain),
        label,
        remaining: (100.0 - used).round().clamp(0.0, 100.0) as i64,
        resets_at_ms,
        duration_mins,
        model,
    })
}

/// A window's duration from the key it was found under.
fn key_duration(key: &str) -> Option<i64> {
    match key {
        "five_hour" | "fiveHour" | "window" => Some(5 * 60),
        "weekly" | "seven_day" | "sevenDay" => Some(WEEK_MINS),
        key if key.starts_with("seven_day_") => Some(WEEK_MINS),
        _ => None,
    }
}

/// `opus` → `Opus`, `sonnet_4` → `Sonnet 4`.
fn model_name(raw: &str) -> String {
    raw.split('_')
        .map(|word| {
            let mut chars = word.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(chars).collect()
            })
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Seconds or milliseconds since the epoch, or an RFC 3339 time, as ms.
fn timestamp_ms(value: &Value) -> Option<i64> {
    if let Some(at) = value.as_i64() {
        // Codex reports seconds since the epoch; Muse milliseconds.
        return Some(if at < 100_000_000_000 { at * 1000 } else { at });
    }
    let text = value.as_str()?;
    eliot_core::parse_rfc3339_timestamp_ms(text)
}

/// A window's name from its duration ("Weekly", "5-hour").
fn label(duration_mins: Option<i64>) -> String {
    match duration_mins {
        Some(WEEK_MINS) => "Weekly".to_owned(),
        Some(mins) if mins > 0 && mins % DAY_MINS == 0 => format!("{}-day", mins / DAY_MINS),
        Some(mins) if mins > 0 && mins % 60 == 0 => format!("{}-hour", mins / 60),
        Some(mins) if mins > 0 => format!("{mins}-minute"),
        _ => "Usage".to_owned(),
    }
}

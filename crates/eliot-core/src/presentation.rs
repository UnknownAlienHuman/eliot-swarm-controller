//! Owner-facing words. Protocol codes remain unchanged for decisions/readback.
//! Plain words only: no internal terms (generation, harness, observe-only),
//! and an unknown outcome reads "couldn't be confirmed", never success.

use std::time::Duration;

use jiff::civil::{DateTime, date};

use crate::Error;
use crate::context::{ReviewWorktreeState, TrustedReviewLabels};
use crate::{AgentState, NativeChildActivityState};

fn fence_width(text: &str) -> usize {
    let longest = text.split(|ch| ch != '`').map(str::len).max().unwrap_or(0);
    3.max(longest + 1)
}

fn fenced_untrusted_len(text: &str) -> usize {
    text.len() + 2 * fence_width(text) + "text\n\n".len()
}

const SECONDS_PER_YEAR: u64 = 31_557_600;
const SECONDS_PER_MONTH: u64 = 2_630_016;
const SECONDS_PER_DAY: u64 = 86_400;

/// Parse the duration syntax accepted by saved Swarm definitions and CLI input.
/// Months and years are fixed elapsed lengths. Fractions must be exactly
/// representable at the precision of the unit.
pub fn parse_elapsed_duration(value: &str) -> Option<Duration> {
    if value == "0" {
        return Some(Duration::ZERO);
    }
    let mut remaining = value.trim_start();
    let mut elapsed = Duration::ZERO;
    loop {
        let unit_start = remaining.find(|c: char| c.is_ascii_alphabetic() || c == 'µ')?;
        let (number, unit_and_rest) = remaining.split_at(unit_start);
        let unit_end = unit_and_rest
            .find(|c: char| !c.is_ascii_alphabetic() && c != 'µ')
            .unwrap_or(unit_and_rest.len());
        let (unit, rest) = unit_and_rest.split_at(unit_end);
        elapsed = add_elapsed_component(elapsed, number, unit)?;
        remaining = rest.trim_start();
        if remaining.is_empty() {
            return Some(elapsed);
        }
    }
}

fn add_elapsed_component(elapsed: Duration, number: &str, unit: &str) -> Option<Duration> {
    let (integer, fraction) = number
        .split_once('.')
        .map_or((number, None), |(integer, fraction)| {
            (integer, Some(fraction))
        });
    let (integer, _) = duration_digits(integer)?;
    let (seconds, nanos) = match unit {
        "ns" | "nsec" | "nanos" => (0, 1),
        "us" | "µs" | "usec" => (0, 1_000),
        "ms" | "msec" | "millis" => (0, 1_000_000),
        "s" | "sec" | "secs" | "second" | "seconds" => (1, 0),
        "m" | "min" | "mins" | "minute" | "minutes" => (60, 0),
        "h" | "hr" | "hrs" | "hour" | "hours" => (3_600, 0),
        "d" | "day" | "days" => (SECONDS_PER_DAY, 0),
        "w" | "wk" | "wks" | "week" | "weeks" => (7 * SECONDS_PER_DAY, 0),
        "M" | "month" | "months" => (SECONDS_PER_MONTH, 0),
        "y" | "yr" | "yrs" | "year" | "years" => (SECONDS_PER_YEAR, 0),
        _ => return None,
    };
    let whole = add_elapsed_parts(
        elapsed,
        integer.checked_mul(seconds)?,
        integer.checked_mul(nanos)?,
    )?;
    let Some(fraction) = fraction else {
        return Some(whole);
    };
    let (digits, places) = duration_digits(fraction)?;
    let divisor = 10_u64.checked_pow(places)?;
    let (scale, fractional_nanos) = match (seconds, nanos) {
        (0, 1) => return None, // Fractional nanoseconds are invalid.
        (0, nanos) => (nanos, true),
        (1 | 60, _) => (seconds * 1_000_000_000, true),
        (seconds, _) => (seconds, false),
    };
    let scaled = digits.checked_mul(scale)?;
    if !scaled.is_multiple_of(divisor) {
        return None;
    }
    let fraction = scaled / divisor;
    if fractional_nanos {
        add_elapsed_parts(whole, 0, fraction)
    } else {
        whole.checked_add(Duration::from_secs(fraction))
    }
}

fn add_elapsed_parts(elapsed: Duration, seconds: u64, nanos: u64) -> Option<Duration> {
    // The input grammar bounds each nanosecond sum before carrying seconds.
    let nanos = nanos.checked_add(elapsed.subsec_nanos().into())?;
    Duration::from_secs(elapsed.as_secs().checked_add(seconds)?)
        .checked_add(Duration::from_nanos(nanos))
}

fn duration_digits(value: &str) -> Option<(u64, u32)> {
    let mut number = 0_u64;
    let mut places = 0_u32;
    for digit in value.chars().filter(|c| !c.is_whitespace()) {
        number = number
            .checked_mul(10)?
            .checked_add(digit.to_digit(10)?.into())?;
        places += 1;
    }
    (places > 0).then_some((number, places))
}

/// Format an elapsed millisecond count using the CLI's compact age notation.
pub fn elapsed_milliseconds_words(ms: u64) -> String {
    let mut seconds = ms / 1_000;
    let mut parts = Vec::new();
    for (scale, short, plural) in [
        (SECONDS_PER_YEAR, "year", "years"),
        (SECONDS_PER_MONTH, "month", "months"),
        (SECONDS_PER_DAY, "day", "days"),
        (3_600, "h", "h"),
        (60, "m", "m"),
        (1, "s", "s"),
    ] {
        let count = seconds / scale;
        seconds %= scale;
        if count > 0 {
            let unit = if count == 1 { short } else { plural };
            parts.push(format!("{count}{unit}"));
        }
    }
    if !ms.is_multiple_of(1_000) {
        parts.push(format!("{}ms", ms % 1_000));
    }
    if parts.is_empty() {
        return "0s".to_owned();
    }
    parts.join(" ")
}

/// Parse RFC 3339 into epoch nanoseconds and report a written leap second.
/// A leap second uses its preceding second with the original fraction.
pub fn parse_rfc3339_epoch_nanos(value: &str) -> Option<(i128, bool)> {
    let (date_time, suffix) = value.split_at_checked(19)?;
    let [
        y1,
        y2,
        y3,
        y4,
        b'-',
        m1,
        m2,
        b'-',
        d1,
        d2,
        b'T' | b't' | b' ',
        h1,
        h2,
        b':',
        min1,
        min2,
        b':',
        s1,
        s2,
    ] = *date_time.as_bytes()
    else {
        return None;
    };
    let pair = |a: u8, b: u8| -> Option<i8> {
        i8::try_from(char::from(a).to_digit(10)? * 10 + char::from(b).to_digit(10)?).ok()
    };
    let year = i16::from(pair(y1, y2)?) * 100 + i16::from(pair(y3, y4)?);
    let second = pair(s1, s2)?;
    let (nanosecond, zone) = if let Some(fraction) = suffix.strip_prefix('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        let precision = digits.min(9);
        let nanos =
            fraction.get(..precision)?.parse::<i32>().ok()? * 10_i32.pow(9 - precision as u32);
        (nanos, &fraction[digits..])
    } else {
        (0, suffix)
    };
    let offset_seconds = match zone {
        "Z" | "z" => 0,
        _ => {
            let (sign, digits) = if let Some(digits) = zone.strip_prefix('+') {
                (1, digits)
            } else {
                (
                    -1,
                    zone.strip_prefix('-').or_else(|| zone.strip_prefix('−'))?,
                )
            };
            let [h1, h2, b':', m1, m2] = *digits.as_bytes() else {
                return None;
            };
            let (hours, minutes) = (i32::from(pair(h1, h2)?), i32::from(pair(m1, m2)?));
            if hours > 23 || minutes > 59 {
                return None;
            }
            sign * (hours * 3_600 + minutes * 60)
        }
    };
    let clock_second = if second == 60 { 59 } else { second };
    let civil = DateTime::new(
        year,
        pair(m1, m2)?,
        pair(d1, d2)?,
        pair(h1, h2)?,
        pair(min1, min2)?,
        clock_second,
        nanosecond,
    )
    .ok()?;
    // Calculate from the civil epoch to support offsets at both ends of the
    // four-digit year range.
    let nanos = civil
        .duration_since(date(1970, 1, 1).at(0, 0, 0, 0))
        .as_nanos();
    Some((
        nanos - i128::from(offset_seconds) * 1_000_000_000,
        second == 60,
    ))
}

/// Unix milliseconds, rounded down, using the native timestamp convention for
/// leap seconds.
pub fn parse_rfc3339_timestamp_ms(value: &str) -> Option<i64> {
    let (nanos, leap_second) = parse_rfc3339_epoch_nanos(value)?;
    let millis = i64::try_from(nanos.div_euclid(1_000_000)).ok()?;
    millis.checked_add(if leap_second { 1_000 } else { 0 })
}

pub fn reason_words(code: &str) -> String {
    let words = match code {
        "created" | "starting" => "Starting",
        "idle" => "Ready for a message",
        "busy" => "Swarm is busy; try again shortly",
        "waiting" => "Waiting for your answer",
        "stopped" => "Stopped",
        "accepted" => "Request accepted",
        "queued" => "Waiting to run",
        "dispatched" => "Sent to the Agent",
        "bad_state" => "The Agent is not ready for this action",
        "stale_generation" => "The task restarted since then; refresh and try again",
        "handed_off" => "This work moved to another Agent",
        "unsupported" => "This action is not supported",
        "unknown" => "The result couldn't be confirmed",
        "unavailable" => "This action is unavailable",
        "not_allowed" => "This action is not permitted here",
        "invalid" => "Check the supplied values",
        "profile_error" => "The settings are not valid",
        "auth_required" => "Sign-in required",
        "not_found" => "The requested item no longer exists",
        "timeout" => "The request took too long",
        "internal" => "Swarm could not complete the request",
        "frame_too_large" => "The reply is too large to display",
        "history_gap" => "Older activity is no longer available",
        "fanout_limit" => "The manager's Agent limit would be exceeded",
        "capacity_unavailable" => "Launch capacity is full",
        "routing_unavailable" => "No model can take this task right now",
        "provider_held" => "The provider is on hold",
        "workspace_unavailable" => "The project folder is unavailable",
        "rate_limited" => "Too many automatic starts in a short time",
        "transfer_in_progress" => "A project transfer is in progress",
        "id_conflict" => "This request was already used for a different action",
        "daemon_restart" => "Interrupted by a Swarm restart",
        "root_exited" => "The agent app exited unexpectedly",
        "stream_eof_without_session_terminal" => {
            "The agent app closed its event stream before reporting the result"
        }
        "plugin_startup_exit" => "The agent app exited during startup",
        "no_progress" => "No progress for a while",
        "no_code_progress" => "Working without writing code",
        "source_unhealthy" => "Lost contact with its agent app",
        "children_unattended" => "Its subagents are unattended",
        "failure" | "failed" | "agent.failed" => "The Agent could not finish",
        "lost" | "agent.lost" => "Lost contact with the Agent",
        "interrupted" => "Interrupted",
        "interrupted_by_owner" | "stopped_by_owner" => "Stopped by you",
        "stopped_without_terminal_result" => "The Agent stopped before reporting the turn result",
        "native_compaction_error" | "native_compaction_reply" => {
            "The agent app reported a compaction error"
        }
        "refused" | "rejected" => "The request was declined",
        "cancelled" => "Cancelled",
        "crashed" => "The Agent software stopped unexpectedly",
        "success" | "completed" | "applied" => "Completed",
        "native_not_dispatched" => "The agent app did not start",
        "native_spawn_refused" | "native_spawn" => "The agent app could not start",
        "native_model_unavailable" => "The model is unavailable",
        "native_rejected" => "The agent app declined the request",
        // Task holds (`blocked:*`) and scheduler claim blockers
        // (`task_claim_blocked_*`, one per `ClaimBlockerReason`).
        "blocked:owner_stop" => "Paused by you",
        "blocked:owner" => "Waiting for you",
        "blocked:route_missing" => "No route is set for this Task",
        "blocked:route_qualification" | "task_claim_blocked_route_qualification" => {
            "The route is not qualified yet"
        }
        "blocked:unclear" => "The Task needs clarification",
        "blocked:secret_scan" => "A secret was found in the result",
        "blocked:permission" => "A permission is missing",
        "task_claim_blocked_definition" => {
            "The Task definition or its project binding blocks the start"
        }
        "task_claim_blocked_prior_custody" => {
            "An earlier Attempt's processes are still being settled"
        }
        "task_claim_blocked_dependencies" => "Waiting for the Tasks it depends on",
        "task_claim_blocked_scope" => "Another Task holds the same scope",
        "task_claim_blocked_capacity" => "Launch capacity is full",
        "task_claim_blocked_hold" => "The provider is on hold",
        "task_claim_blocked_disk_reserve" | "task_claim_blocked_queue_pressure" => {
            "Free space is below the configured disk reserve"
        }
        _ => return code.replace(['_', '.'], " "),
    };
    words.to_owned()
}

/// A count with its noun in the right number: "1 turn", "2 turns" (never
/// "turn(s)").
pub fn count_words(count: impl Into<u64>, one: &str, many: &str) -> String {
    let count = count.into();
    format!("{count} {}", if count == 1 { one } else { many })
}

pub fn origin_words(origin: &str) -> &'static str {
    match origin {
        "provider" => "Model service",
        "provider_policy" => "Model service policy",
        "environment" => "This computer",
        "harness" | "harness_contract_mismatch" => "Agent software",
        "swarm" => "Swarm",
        "user" | "owner" => "You",
        _ => "Cause not determined",
    }
}

/// Liveness class for an Agent row. `Working` groups `Created`, `Starting`
/// and `Busy`; `Failed`, `Lost` and `Unknown` stay separate so deletion
/// (`Stopped` or `Failed` only) and liveness (not `Stopped`, `Failed` or
/// `Lost`) derive from the class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentClass {
    Working,
    Waiting,
    Ready,
    Stopped,
    Failed,
    Lost,
    Unknown,
}

/// UI tone for an Agent row. The desktop maps this to its row mark
/// (`Working`, `Waiting`, `Idle`, `Failed`, none); the CLI ignores it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentTone {
    Working,
    Waiting,
    Idle,
    Failed,
    None,
}

/// One verdict for an Agent row: its class, owner-facing label and UI tone.
/// This is the only definition of Agent state words; Store, daemon, desktop
/// and CLI call [`agent_verdict`] instead of matching on the state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AgentVerdict {
    pub class: AgentClass,
    pub label: &'static str,
    pub tone: AgentTone,
}

/// Classify an Agent row from its lifecycle state and native-child activity.
/// A native child reads as its observed activity, as "Ended with parent"
/// once its lifecycle stopped, and an unknown activity falls through to the
/// lifecycle state.
pub fn agent_verdict(
    state: AgentState,
    activity: Option<NativeChildActivityState>,
) -> AgentVerdict {
    if activity.is_some() && state == AgentState::Stopped {
        return AgentVerdict {
            class: AgentClass::Stopped,
            label: "Ended with parent",
            tone: AgentTone::None,
        };
    }
    if let Some(activity) = activity {
        match activity {
            NativeChildActivityState::Running => {
                return AgentVerdict {
                    class: AgentClass::Working,
                    label: "Working",
                    tone: AgentTone::Working,
                };
            }
            NativeChildActivityState::Idle => {
                return AgentVerdict {
                    class: AgentClass::Ready,
                    label: "Idle",
                    tone: AgentTone::Idle,
                };
            }
            NativeChildActivityState::Interrupted => {
                return AgentVerdict {
                    class: AgentClass::Ready,
                    label: "Interrupted",
                    tone: AgentTone::Idle,
                };
            }
            NativeChildActivityState::Stopped => {
                return AgentVerdict {
                    class: AgentClass::Ready,
                    label: "Stopped",
                    tone: AgentTone::Idle,
                };
            }
            NativeChildActivityState::Lost => {
                return AgentVerdict {
                    class: AgentClass::Ready,
                    label: "Lost",
                    tone: AgentTone::Failed,
                };
            }
            NativeChildActivityState::Unknown => {}
        }
    }
    match state {
        AgentState::Created | AgentState::Starting => AgentVerdict {
            class: AgentClass::Working,
            label: "Starting",
            tone: AgentTone::Working,
        },
        AgentState::Busy => AgentVerdict {
            class: AgentClass::Working,
            label: "Working",
            tone: AgentTone::Working,
        },
        AgentState::Waiting => AgentVerdict {
            class: AgentClass::Waiting,
            label: "Waiting for you",
            tone: AgentTone::Waiting,
        },
        AgentState::Idle => AgentVerdict {
            class: AgentClass::Ready,
            label: "Ready",
            tone: AgentTone::Idle,
        },
        AgentState::Stopped => AgentVerdict {
            class: AgentClass::Stopped,
            label: "Stopped",
            tone: AgentTone::None,
        },
        AgentState::Failed => AgentVerdict {
            class: AgentClass::Failed,
            label: "Failed",
            tone: AgentTone::Failed,
        },
        AgentState::Lost => AgentVerdict {
            class: AgentClass::Lost,
            label: "Lost",
            tone: AgentTone::Failed,
        },
        AgentState::Unknown => AgentVerdict {
            class: AgentClass::Unknown,
            label: "State couldn't be confirmed",
            tone: AgentTone::Failed,
        },
    }
}

/// Shared words lead, followed by the daemon's specific explanation intact,
/// including colons or the text `origin:`.
pub fn reason_message(code: &str, message: &str) -> String {
    // The words already name the code: drop a repeated " (code)" from the
    // daemon's explanation so the owner reads each fact once.
    let message = message.replacen(&format!(" ({code})"), "", 1);
    if message.trim().is_empty() {
        reason_words(code)
    } else {
        format!("{}: {message}", reason_words(code))
    }
}

impl Error {
    pub fn user_message(&self) -> String {
        reason_message(self.code.as_str(), &self.message)
    }
}

impl crate::api::DiagnoseStep {
    pub fn user_message(&self) -> String {
        if self.kind == "worktree.remove"
            && let (Some(code), Some(message)) = (self.code.as_deref(), self.message.as_deref())
        {
            return format!("{code}: {message}");
        }
        if self.kind == "process" {
            let words = reason_words(self.code.as_deref().unwrap_or("unknown"));
            return match self
                .message
                .as_deref()
                .filter(|reason| !reason.trim().is_empty())
            {
                Some(reason) => format!("{words}: {}", reason_words(reason)),
                None => words,
            };
        }
        if self.kind == "agent"
            && self.message.is_none()
            && let Some(code) = self.code.as_deref()
        {
            let state =
                serde_json::from_value::<AgentState>(serde_json::Value::String(code.to_owned()));
            // A bare busy or unknown agent step reads as its row label.
            if let Ok(state) = state
                && matches!(state, AgentState::Busy | AgentState::Unknown)
            {
                return agent_verdict(state, None).label.to_owned();
            }
        }
        reason_message(
            self.code.as_deref().unwrap_or("unknown"),
            self.message.as_deref().unwrap_or_default(),
        )
    }
}
/// Quote one external text body with a delimiter longer than every backtick run.
/// Compose trusted labels and metadata outside the returned block.
pub fn fence_untrusted_text(text: &str) -> String {
    let fence = "`".repeat(fence_width(text));
    format!("{fence}text\n{text}\n{fence}")
}

/// Render an insertion using the verified submitting principal as its sender.
pub fn swarm_note(text: &str, principal: &str) -> String {
    swarm_note_with_labels(text, principal, None)
}

/// Render daemon-verified review labels before the single untrusted-body fence.
pub fn swarm_note_with_trusted_review_labels(
    text: &str,
    principal: &str,
    labels: &TrustedReviewLabels,
) -> String {
    swarm_note_with_labels(text, principal, Some(labels))
}

fn swarm_note_with_labels(
    text: &str,
    principal: &str,
    labels: Option<&TrustedReviewLabels>,
) -> String {
    let sender = match principal.split_once(':') {
        Some(("agent", identity)) => identity.split(':').next().unwrap_or("Swarm"),
        Some(("project", _)) => "project rule",
        _ if principal == "owner" => "owner",
        _ if principal == "swarm_rule" => "Swarm rule",
        _ => "Swarm",
    };
    let trusted_labels = labels.map_or_else(String::new, |labels| {
        let worktree_state = match labels.worktree_state {
            ReviewWorktreeState::CurrentAtDeliveryCheck => "still current at delivery check",
            ReviewWorktreeState::ChangedOrUnconfirmedAtDeliveryCheck => {
                "changed or could not be confirmed at delivery check"
            }
        };
        format!(
            "Worktree fingerprint: {:?}\nWorktree state: {worktree_state}\n",
            labels.worktree_fingerprint
        )
    });
    format!(
        "[Swarm note from {sender}] This adds to your task and does not replace it.\n{trusted_labels}{}",
        fence_untrusted_text(text)
    )
}

/// Quote the longest UTF-8 prefix that leaves room for both delimiters.
/// Returns an empty block when there is no room for the minimum frame.
pub fn fence_untrusted_prefix(text: &str, budget: usize) -> (&str, String) {
    if fenced_untrusted_len("") > budget {
        return ("", String::new());
    }
    let excerpt = &text[..text.floor_char_boundary(budget)];
    if fenced_untrusted_len(excerpt) <= budget {
        return (excerpt, fence_untrusted_text(excerpt));
    }
    let mut low = 0;
    let mut high = excerpt.len();
    let mut best = "";
    while low < high {
        let middle = low + (high - low) / 2;
        let excerpt = &text[..text.floor_char_boundary(middle)];
        if fenced_untrusted_len(excerpt) <= budget {
            best = excerpt;
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    (best, fence_untrusted_text(best))
}

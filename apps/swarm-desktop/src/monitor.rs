//! Swarm monitor: demand-driven rows, honest counters and UI-only metric
//! history, as pure logic plus one bounded refresh read.
//!
//! One refresh reads one bounded multi-state `agent.list` page with joined
//! observations and scoped state totals (and, every `STOPPED_EVERY`
//! refreshes, the stopped rows for Recently stopped), for the selected
//! Agent only, `agent.get`, `usage.summary`, `diagnose` and unread mail, and, while
//! the pane's Agents tab shows, its task's tree (one `agent.list` by
//! hierarchy root). No per-Agent timers,
//! no `agent.stats` per row, at most `MAX_CONCURRENT_READS` reads at once,
//! and only while the monitor is open. The app's sidebar cadence owns the
//! one bounded attention read for both surfaces; it has its own cursor.
//!
//! The panel shows what matters: Needs attention (waiting for the owner,
//! failed, lost, a controlled Agent whose state is not confirmed, or an open
//! attention report), Working (busy or starting), Idle, and a collapsed
//! Recently stopped. Children nest under their parent row, collapsed:
//! native observed subagents and Swarm workers alike. Every row sits in its
//! own group, as the charts count it; a worker that needs attention is
//! named on its parent's row.
//!
//! `ProcessStatsView` carries cumulative `cpu_time_ns`, not a rate. A rate
//! is derived here only between two distinct samples of the same process
//! identities (boot id, pid, start time), as core-equivalent percent
//! (`100 × ΔCPU / Δelapsed`, may exceed 100). A changed process set marks the
//! point partial; an unusable interval stays unknown. Repeating a cached
//! sample adds no point. The history is UI-only and capped.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;

use eliot_core::api::{
    AgentGetResponse, AgentListRequest, AgentListResponse, AgentListRow, DiagnoseResponse,
    ObservationView, ProcessStatsView, UsageSummaryResponse, WorkSummaryView, stats_coverage_name,
};
use eliot_core::{AgentState, NativeChildActivityState};
use futures_util::StreamExt;

use crate::client::{self, MAX_CONCURRENT_READS};

/// Refresh period while the monitor is open.
pub const PERIOD_MS: u64 = 2_000;
/// A refresh that reads a list (the fleet, the task's tree) starts at least
/// this long after the last one: the sidebar's cadence, so the one list
/// read that feeds both is never more frequent than the sidebar's own.
pub const LIST_PERIOD_MS: u64 = 10_000;
/// Without an event, the fleet (its CPU and memory samples) is read again
/// after this long; an event reads it at once (no sooner than
/// [`PERIOD_MS`] after the last read).
pub const QUIET_PERIOD_MS: u64 = 10_000;
/// While the window is minimized or hidden the reads pause; it is checked
/// this often, locally (no daemon request).
pub const HIDDEN_CHECK_MS: u64 = 500;
/// The events that change what the fleet shows: lifecycle, turns,
/// requests and attention reports (not tool or token traffic).
pub const FLEET_KINDS: [&str; 14] = [
    "agent.created",
    "agent.failed",
    "agent.lost",
    "agent.stopped",
    "session.ready",
    "session.ended",
    "turn.started",
    "turn.completed",
    "turn.unknown",
    "turn.resolved",
    "request.opened",
    "request.closed",
    "request.resolved",
    ATTENTION_KIND,
];

/// The event filter the fleet follows: every Agent's [`FLEET_KINDS`], or
/// one Agent's while only its Details show.
pub fn fleet_filter(agent: Option<&str>) -> eliot_core::api::EventsFilter {
    eliot_core::api::EventsFilter {
        agents: agent.map(str::to_owned).into_iter().collect(),
        kinds: FLEET_KINDS.iter().map(|kind| (*kind).to_owned()).collect(),
        sources: Vec::new(),
    }
}
/// The event filter the pane's Agents tab follows: these Agents' fleet
/// events (the task's tree as last read, and its root).
pub fn tree_filter(agents: Vec<String>) -> eliot_core::api::EventsFilter {
    eliot_core::api::EventsFilter {
        agents,
        kinds: FLEET_KINDS.iter().map(|kind| (*kind).to_owned()).collect(),
        sources: Vec::new(),
    }
}

/// Rows the Agents tab reads of one task's tree (managers, workers and
/// observed subagents, stopped ones included).
pub const TREE_ROWS: usize = 200;
/// Unread mail deliveries Details › Mail shows.
pub const MAIL_ROWS: usize = 20;

/// Rows displayed per live state from the bounded fleet page.
pub const ROWS_PER_STATE: usize = 100;
/// Total live rows read in one page; per-state counts reveal any shortfall.
pub const FLEET_ROWS: usize = ROWS_PER_STATE * ROW_STATES.len();
/// Stopped rows read for Recently stopped (one page).
pub const STOPPED_ROWS: usize = 1_000;
/// The stopped rows are read again every this many refreshes (the total
/// every refresh).
pub const STOPPED_EVERY: u64 = 10;
/// Recently stopped: last changed within a day.
pub const RECENT_MS: i64 = 24 * 60 * 60 * 1000;
/// How far back the first attention read starts.
pub const ATTENTION_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;
/// The daemon's typed attention report kind (`docs/spec/monitoring.md`).
pub const ATTENTION_KIND: &str = "x.user.agent.attention";
/// `events.read` calls one refresh spends on attention reports (each scans
/// at most 1,000 journal rows server-side).
pub const ATTENTION_SCAN_PAGES: usize = 4;
/// Loss origins (`swarm why`) read per refresh; more continue next time.
pub const LOSS_READS: usize = 4;
/// UI-only samples kept per Agent series.
pub const RING_CAPACITY: usize = 600;
/// Bars drawn per graph; never more than useful at this width.
pub const GRAPH_BARS: usize = 60;

/// Live states read as rows, attention first; idle sessions still hold
/// processes.
pub const ROW_STATES: [AgentState; 8] = [
    AgentState::Waiting,
    AgentState::Failed,
    AgentState::Lost,
    AgentState::Unknown,
    AgentState::Busy,
    AgentState::Starting,
    AgentState::Created,
    AgentState::Idle,
];
/// States only counted every refresh.
pub const COUNT_STATES: [AgentState; 1] = [AgentState::Stopped];

/// The monitor's sections, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Group {
    Attention,
    Working,
    Idle,
    UnparentedSubagents,
    Stopped,
}

/// One open attention report: its incident and reason code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Incident {
    pub incident_id: String,
    reported_at: i64,
    pub reason: String,
    /// A `no_code_progress` report's basis: the later of the last write or
    /// commit and the turn's start (ms since the epoch).
    pub code_progress_at: Option<i64>,
}

impl Incident {
    /// The Agent works without writing code (`no_code_progress`).
    pub fn no_code(&self) -> bool {
        self.reason == NO_CODE_PROGRESS
    }

    /// What the report says, in words: "Working without writing code for
    /// 14m" for `no_code_progress`, else the reason's words.
    pub fn words(&self, now_ms: i64) -> String {
        if !self.no_code() {
            return attention_words(&self.reason);
        }
        match self.code_progress_at {
            Some(at) => match crate::nav::short_age(now_ms, at).as_str() {
                "now" => "Working without writing code".to_owned(),
                age => format!("Working without writing code for {age}"),
            },
            None => "Working without writing code".to_owned(),
        }
    }
}

/// The attention reason of an Agent that works without writing code
/// (`docs/spec/monitoring.md`, "Git-aware attention: no_code_progress").
pub const NO_CODE_PROGRESS: &str = "no_code_progress";

/// How long ago, as the sidebar says it: "just now", "3m ago", "2h ago".
fn ago(now_ms: i64, at_ms: i64) -> String {
    match crate::nav::short_age(now_ms, at_ms).as_str() {
        "now" => "just now".to_owned(),
        age => format!("{age} ago"),
    }
}

/// Why the daemon could not measure an Agent's code work, in words
/// ([`WorkSummaryView::reason`]): the reason, never a zero count.
pub fn work_reason_words(reason: &str) -> String {
    match reason {
        "no_workspace" => "No folder to watch".to_owned(),
        "pending" => "Git not read yet".to_owned(),
        "git_unavailable" => "Git status unavailable".to_owned(),
        "cap_exceeded" => "Too many changes to count".to_owned(),
        "partial_status" => "Git status incomplete".to_owned(),
        "no_base_oid" => "No base commit to compare with".to_owned(),
        "unborn_head" => "No commit in this checkout yet".to_owned(),
        "invalid_oid" => "Git reported an invalid commit".to_owned(),
        "diverged_from_base" => "Branch left its base commit".to_owned(),
        "unavailable" => "Code work not measured".to_owned(),
        other => format!("Code work not measured ({})", other.replace('_', " ")),
    }
}

/// The latest write or commit: which it was, and when.
fn last_code(work: &WorkSummaryView) -> Option<(&'static str, i64)> {
    match (work.last_write_at, work.last_commit_at) {
        (Some(write), Some(commit)) if commit > write => Some(("committed", commit)),
        (Some(write), _) => Some(("wrote", write)),
        (None, Some(commit)) => Some(("committed", commit)),
        (None, None) => None,
    }
}

/// The parts of a measured work line: lines, files, commits (only when
/// there are some, so the line stays short) and the latest write.
fn work_parts(work: &WorkSummaryView, now_ms: i64) -> Vec<String> {
    let (insertions, deletions, files, commits) = (
        work.insertions.unwrap_or_default(),
        work.deletions.unwrap_or_default(),
        work.files_changed.unwrap_or_default(),
        work.commits_ahead.unwrap_or_default(),
    );
    let last = last_code(work).map(|(verb, at)| format!("{verb} {}", ago(now_ms, at)));
    if insertions == 0 && deletions == 0 && files == 0 && commits == 0 {
        let mut parts = vec!["No code changes yet".to_owned()];
        parts.extend(last);
        return parts;
    }
    let mut parts = vec![
        format!(
            "+{} \u{2212}{}",
            group(insertions as i64),
            group(deletions as i64)
        ),
        eliot_core::count_words(files, "file", "files"),
    ];
    if commits > 0 {
        parts.push(eliot_core::count_words(commits, "commit", "commits"));
    }
    parts.extend(last);
    parts
}

/// The compact work line of a row (`docs/spec/monitoring.md`, "Git-aware
/// work summary"): "+120 −30 · 4 files · 2 commits · wrote 3m ago", or why
/// Git could not be measured, never zeros.
pub fn work_line(work: &WorkSummaryView, now_ms: i64) -> String {
    if !work.available {
        return work_reason_words(work.reason.as_deref().unwrap_or("unavailable"));
    }
    work_parts(work, now_ms).join(" · ")
}

/// [`work_line`] in words, for a row's accessible name.
pub fn work_words(work: &WorkSummaryView, now_ms: i64) -> String {
    if !work.available {
        return format!(
            "code work: {}",
            work_reason_words(work.reason.as_deref().unwrap_or("unavailable"))
        );
    }
    let insertions = work.insertions.unwrap_or_default();
    let deletions = work.deletions.unwrap_or_default();
    let mut parts = work_parts(work, now_ms);
    if parts.first().is_some_and(|first| first.starts_with('+')) {
        parts[0] = format!("{insertions} lines added, {deletions} removed");
    }
    format!("code work: {}", parts.join(", "))
}

/// The Details pane's work summary: files and lines, the last write and
/// commit when there was one, and this turn's tool calls and messages
/// while one runs; why instead of the Git counts when they could not be
/// measured. Commits ahead are on the Branch row, the turn's state in the
/// header.
pub fn work_detail_lines(work: &WorkSummaryView, now_ms: i64) -> Vec<String> {
    let mut lines = Vec::new();
    if work.available {
        let count = |value: Option<u64>| value.unwrap_or_default();
        lines.push(format!(
            "{} changed · +{} \u{2212}{} lines",
            eliot_core::count_words(count(work.files_changed), "file", "files"),
            group(count(work.insertions) as i64),
            group(count(work.deletions) as i64)
        ));
        if let Some(at) = work.last_write_at {
            lines.push(format!("Last write {} ({})", ago(now_ms, at), clock(at)));
        }
        if let Some(at) = work.last_commit_at {
            lines.push(format!("Last commit {} ({})", ago(now_ms, at), clock(at)));
        }
    } else {
        lines.push(work_reason_words(
            work.reason.as_deref().unwrap_or("unavailable"),
        ));
    }
    if let (Some(tools), Some(messages)) = (work.tool_calls, work.messages) {
        lines.push(format!(
            "This turn: {} · {}",
            eliot_core::count_words(tools, "tool call", "tool calls"),
            eliot_core::count_words(messages, "message", "messages")
        ));
    }
    lines
}

/// Convert an epoch-millisecond instant to the system-local time zone.
pub(crate) fn local_zoned(ms: i64) -> Option<jiff::ZonedDateTime> {
    jiff::Timestamp::from_millisecond(ms)
        .ok()
        .map(|timestamp| timestamp.to_zoned_datetime(jiff::tz::TimeZone::system()))
}

/// The start of the local day, preserving the earliest fold and rejecting gaps.
pub(crate) fn today_start_ms() -> i64 {
    let now = jiff::ZonedDateTime::now();
    let midnight = now.date().at(0, 0, 0, 0);
    let resolution = now.time_zone().to_ambiguous_timestamp(midnight);
    if matches!(resolution.offset(), jiff::tz::AmbiguousOffset::Gap { .. }) {
        return 0;
    }
    resolution
        .earlier()
        .map(|start| start.as_millisecond())
        .unwrap_or(0)
}

/// A local time of day, with the date when it is not today.
pub(crate) fn clock(at_ms: i64) -> String {
    let Some(at) = local_zoned(at_ms) else {
        return "time unknown".to_owned();
    };
    let format = if at.date() == jiff::ZonedDateTime::now().date() {
        "%H:%M"
    } else {
        "%b %-d, %H:%M"
    };
    at.strftime(format).to_string()
}

/// An attention reason code in words.
pub fn attention_words(reason: &str) -> String {
    eliot_core::reason_words(reason)
}

/// Lower ranks need attention first: pending requests, then unknown
/// outcomes and failures, then active work.
pub fn attention_rank(state: AgentState) -> u8 {
    match state {
        AgentState::Waiting => 0,
        AgentState::Failed => 1,
        AgentState::Lost => 2,
        AgentState::Unknown => 3,
        AgentState::Busy => 4,
        AgentState::Starting => 5,
        AgentState::Created => 6,
        AgentState::Idle => 7,
        AgentState::Stopped => 8,
    }
}

/// Observation summary of one row; unknown stays unknown.
#[derive(Clone, Debug, PartialEq)]
pub enum Obs {
    Unavailable(String),
    Data {
        rss_bytes: Option<u64>,
        cpu_time_ns: Option<u64>,
        sampled_at: Option<i64>,
        age_ms: Option<i64>,
        ttl_ms: i64,
        coverage: String,
        clock_regressed: bool,
        error: Option<String>,
        processes: usize,
        /// Processes not known to have exited (running or unknown).
        live_processes: usize,
        processes_truncated: bool,
    },
}

impl Obs {
    pub fn from_view(view: Option<&ObservationView>) -> Self {
        match view {
            None => Self::Unavailable("missing from the reply".to_owned()),
            Some(ObservationView::Unavailable { error_code, .. }) => {
                Self::Unavailable(error_code.clone())
            }
            Some(ObservationView::Data(data)) => {
                let stats = &data.stats;
                Self::Data {
                    rss_bytes: stats.rss_bytes,
                    cpu_time_ns: stats.cpu_time_ns,
                    sampled_at: stats.sampled_at,
                    age_ms: stats.age_ms,
                    ttl_ms: stats.ttl_ms,
                    coverage: stats_coverage_name(stats.coverage).to_owned(),
                    clock_regressed: stats.clock_regressed,
                    error: stats.error.clone(),
                    processes: data.processes.len(),
                    live_processes: data
                        .processes
                        .iter()
                        .filter(|process| process.state != eliot_core::ProcessState::Exited)
                        .count(),
                    processes_truncated: data.processes_truncated,
                }
            }
        }
    }

    /// Freshness as the daemon reported it, in words: sample age against
    /// its TTL, partial coverage and clock regression only when they apply;
    /// never inferred from the refresh time.
    pub fn freshness(&self) -> String {
        match self {
            Self::Unavailable(_) => "Process activity is not observed for this Agent.".to_owned(),
            Self::Data {
                age_ms,
                ttl_ms,
                coverage,
                clock_regressed,
                error,
                sampled_at,
                ..
            } => {
                if sampled_at.is_none() {
                    return "Not sampled yet.".to_owned();
                }
                let mut text = match age_ms {
                    Some(age) if *age > *ttl_ms => {
                        format!("Out of date: last sampled {} ago.", seconds(*age))
                    }
                    Some(age) => format!("Sampled {} ago.", seconds(*age)),
                    None => "Sampled; its age was not reported.".to_owned(),
                };
                if coverage == "partial" {
                    text.push_str(" Some processes could not be read.");
                }
                if *clock_regressed {
                    text.push_str(" The clock went back; the rate restarts.");
                }
                if let Some(error) = error {
                    text.push_str(&format!(" {error}"));
                }
                text
            }
        }
    }

    /// The Agent's processes not known to have exited (0 when unobserved).
    pub fn live_processes(&self) -> usize {
        match self {
            Self::Data { live_processes, .. } => *live_processes,
            Self::Unavailable(_) => 0,
        }
    }

    pub fn cpu_time_ns(&self) -> Option<u64> {
        match self {
            Self::Data { cpu_time_ns, .. } => *cpu_time_ns,
            Self::Unavailable(_) => None,
        }
    }
}

fn seconds(ms: i64) -> String {
    let secs = ms / 1000;
    match secs {
        s if s < 60 => format!("{s} s"),
        s if s < 3600 => format!("{} min", s / 60),
        s => format!("{} h {} min", s / 3600, (s % 3600) / 60),
    }
}

/// What is live, in words: "2 working · 1 needs attention · 3 idle", each
/// part only when it has Agents; "All quiet" when nothing is live.
pub fn live_words(working: usize, attention: usize, idle: usize) -> String {
    live_parts(working, attention, idle).join(" · ")
}

/// The parts of [`live_words`], one count each ("2 working", "1 needs
/// attention"); just "All quiet" when nothing is live.
pub fn live_parts(working: usize, attention: usize, idle: usize) -> Vec<String> {
    let mut parts = Vec::new();
    if working > 0 {
        parts.push(format!("{working} working"));
    }
    if attention > 0 {
        parts.push(format!(
            "{attention} {}",
            if attention == 1 {
                "needs attention"
            } else {
                "need attention"
            }
        ));
    }
    if idle > 0 {
        parts.push(format!("{idle} idle"));
    }
    if parts.is_empty() {
        parts.push("All quiet".to_owned());
    }
    parts
}

/// How long ago, compactly: "12 s", "4 min", "3 h", "2 d".
pub fn elapsed_label(ms: i64) -> String {
    let secs = ms.max(0) / 1000;
    match secs {
        s if s < 60 => format!("{s} s"),
        s if s < 3600 => format!("{} min", s / 60),
        s if s < 86_400 => format!("{} h", s / 3600),
        s => format!("{} d", s / 86_400),
    }
}

/// A restart loss is identified by structured facts, never summary prose.
pub fn restart_loss(reply: &DiagnoseResponse) -> bool {
    eliot_core::api::diagnosis_reason(&reply.steps).is_some_and(|step| {
        step.origin.as_deref() == Some("swarm")
            && step.failure_where.as_deref() == Some("daemon.restart")
    })
}

pub const RESTART_LOSS_WORDS: &str = "Interrupted by a Swarm restart";

/// A turn outcome in words ("completed", "interrupted", "failed",
/// "ended without a confirmed result").
pub fn outcome_words(outcome: &str) -> String {
    match outcome {
        "success" | "completed" => "completed".to_owned(),
        "unknown" => "ended without a confirmed result".to_owned(),
        other => other.replace('_', " "),
    }
}

/// An Agent state in words, for people.
pub fn state_words(state: AgentState) -> &'static str {
    match state {
        AgentState::Unknown => "State couldn't be confirmed",
        AgentState::Created | AgentState::Starting => "Starting",
        AgentState::Idle => "Ready",
        AgentState::Busy => "Working",
        AgentState::Waiting => "Waiting for you",
        AgentState::Stopped => "Stopped",
        AgentState::Failed => "Failed",
        AgentState::Lost => "Lost",
    }
}

/// The selected structured diagnosis reason, in words; healthy state alone
/// does not create a failure notice.
pub fn diagnosis_line(reply: &DiagnoseResponse) -> Option<String> {
    if restart_loss(reply) {
        return Some(RESTART_LOSS_WORDS.to_owned());
    }
    let step = eliot_core::api::diagnosis_reason(&reply.steps)?;
    let code = step.code.as_deref().unwrap_or("unknown");
    let origin = step.origin.as_deref().unwrap_or("unknown");
    if origin == "unknown"
        && step.message.is_none()
        && !matches!(
            code,
            "failure"
                | "failed"
                | "lost"
                | "agent.failed"
                | "agent.lost"
                | "interrupted"
                | "refused"
                | "crashed"
        )
    {
        return None;
    }
    Some(format!(
        "{}: {}",
        eliot_core::origin_words(origin),
        step.user_message()
    ))
}

/// The whole "What went wrong" block as text for Copy details: the
/// summary, every step with its code, message, where, origin and evidence,
/// exit code, NTSTATUS and time, and the Owner's action when one applies.
pub fn diagnosis_details(reply: &DiagnoseResponse, owner_action: Option<&str>) -> String {
    let mut lines = vec![reply.summary.clone()];
    if let Some(preceded) = reply.preceded_by.as_deref() {
        lines.push(format!("Preceded by: {preceded}"));
    }
    for step in &reply.steps {
        let mut parts = vec![step.kind.clone()];
        parts.extend(step.code.as_ref().map(|code| format!("code {code}")));
        parts.extend(step.message.clone());
        parts.extend(step.failure_where.as_ref().map(|at| format!("where {at}")));
        parts.extend(
            step.origin
                .as_ref()
                .map(|origin| match &step.origin_evidence {
                    Some(evidence) => format!("origin {origin} ({evidence})"),
                    None => format!("origin {origin}"),
                }),
        );
        parts.extend(step.exit_code.map(|code| format!("exit {code}")));
        parts.extend(
            step.ntstatus
                .as_ref()
                .map(|status| format!("NTSTATUS {status}")),
        );
        parts.extend(step.at.map(clock));
        lines.push(format!("- {}", parts.join(" · ")));
    }
    if let Some(action) = owner_action {
        lines.push(format!("Owner action: {action}"));
    }
    lines.join("\n")
}

pub fn bytes_label(bytes: Option<u64>) -> String {
    match bytes {
        None => "—".to_owned(),
        Some(bytes) if bytes >= 1 << 30 => format!("{:.2} GiB", bytes as f64 / (1u64 << 30) as f64),
        Some(bytes) => format!("{:.0} MiB", bytes as f64 / (1u64 << 20) as f64),
    }
}

pub fn cpu_time_label(ns: Option<u64>) -> String {
    match ns {
        None => "—".to_owned(),
        Some(ns) => format!("{:.1} s CPU", ns as f64 / 1e9),
    }
}

/// One monitor row: identity, state and the observation summary.
#[derive(Clone, Debug, PartialEq)]
pub struct MonitorRow {
    pub id: String,
    /// The sidebar's title for the Agent ([`crate::nav::summary_title`]).
    pub title: String,
    pub generation: i64,
    /// Current manager (durable parent link), if any.
    pub parent: Option<String>,
    pub state: AgentState,
    pub harness: String,
    /// The model the harness last reported ([`AgentSummary::model`]).
    pub model: Option<String>,
    pub active_turn: Option<String>,
    pub status_line: Option<String>,
    pub activity: Option<NativeChildActivityState>,
    pub last_progress_at: Option<i64>,
    pub progress_age_ms: Option<i64>,
    pub last_outcome: Option<String>,
    /// Fleet token count from the shared [`AgentSummary::fleet_usage`]
    /// derivation from normalized input, cached input and output.
    pub tokens: Option<i64>,
    /// Provenance of [`MonitorRow::tokens`]: `"turn"` or `"session"`,
    /// matching the summary `usage_scope`. `None` exactly when `tokens`
    /// is `None`; a session count never renders without its marker.
    pub tokens_scope: Option<String>,
    pub tokens_partial: bool,
    pub obs: Obs,
    /// A native observed child (the daemon reports `activity` only for
    /// those): it nests under its parent.
    pub native_child: bool,
    /// Last change of the Agent record (ms since the epoch).
    pub updated_at: i64,
    /// The Agent's project label (its workspace path, as listed).
    pub project: String,
    /// The authorization scope the server compares for moves and handoffs,
    /// when it differs from [`Self::project`].
    pub project_scope: Option<String>,
    /// A chat without a project (listed under Chats, not a project).
    pub chat: bool,
    /// The Git-aware work summary ([`AgentSummary::work`]); `None` on an
    /// older daemon.
    pub work: Option<WorkSummaryView>,
}

/// `1234567` as `1,234,567`.
pub fn group(value: i64) -> String {
    let digits = value.abs().to_string();
    let mut out = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    if value < 0 { format!("-{out}") } else { out }
}

/// Fleet token label for one monitor row: the grouped count and, in
/// words, what it covers ("1,234 tokens · last turn", "47,272 tokens ·
/// whole session"), or an em dash when the summary carries no usage. The
/// words are what stop a session fallback from passing as turn usage.
pub fn tokens_label(row: &MonitorRow) -> String {
    match (row.tokens, row.tokens_scope.as_deref()) {
        (Some(tokens), Some(scope)) => format!(
            "{} {}tokens · {}",
            group(tokens),
            if row.tokens_partial { "reported " } else { "" },
            if scope == "session" {
                "whole session"
            } else {
                "last turn"
            }
        ),
        _ => "—".to_owned(),
    }
}

impl MonitorRow {
    pub fn from_list(row: &AgentListRow) -> Self {
        let summary = &row.summary;
        let (tokens, tokens_scope) = match summary.fleet_usage() {
            Some((tokens, scope)) => (Some(tokens), Some(scope.to_owned())),
            None => (None, None),
        };
        Self {
            id: summary.id.clone(),
            title: crate::nav::summary_title(summary),
            generation: summary.generation,
            parent: summary.parent.clone(),
            state: summary.state,
            harness: summary.harness.clone(),
            model: summary.model.clone(),
            active_turn: summary.active_turn.clone(),
            status_line: eliot_core::api::agent_status_line(
                summary.active_turn.as_deref(),
                summary.provider_hold.as_ref(),
                summary.native_notice.as_ref(),
                crate::handoff::now_ms(),
            ),
            activity: summary.activity.as_ref().map(|activity| activity.state),
            last_progress_at: summary.last_progress_at,
            progress_age_ms: summary.progress_age_ms,
            last_outcome: summary
                .last_outcome
                .map(|outcome| outcome.as_str().to_owned()),
            tokens,
            tokens_scope,
            tokens_partial: summary.fleet_usage_is_partial(),
            obs: Obs::from_view(row.observation.as_ref()),
            native_child: summary.activity.is_some(),
            updated_at: summary.updated_at,
            project: summary.project.clone(),
            project_scope: summary.project_scope.clone(),
            chat: summary.chat,
            work: summary.work.clone(),
        }
    }

    /// The row's status in words. A native child reads as its observed
    /// activity, and as "Ended with parent" once its parent's session ended
    /// (`ended_with_parent`, `docs/spec/core.md`).
    pub fn status_words(&self) -> &'static str {
        if !self.native_child {
            return state_words(self.state);
        }
        match (self.state, self.activity) {
            (AgentState::Stopped, _) => "Ended with parent",
            (_, Some(NativeChildActivityState::Running)) => "Working",
            (_, Some(NativeChildActivityState::Idle)) => "Idle",
            (_, Some(NativeChildActivityState::Interrupted)) => "Interrupted",
            (_, Some(NativeChildActivityState::Stopped)) => "Stopped",
            (_, Some(NativeChildActivityState::Lost)) => "Lost",
            _ => state_words(self.state),
        }
    }

    /// The Agent ended (stopped, failed or lost): it has no live process.
    pub fn ended(&self) -> bool {
        matches!(
            self.state,
            AgentState::Stopped | AgentState::Failed | AgentState::Lost
        )
    }

    /// A lost or failed Agent Swarm controls, with no open turn: Resume
    /// starts its next generation.
    pub fn resumable(&self) -> bool {
        matches!(self.state, AgentState::Lost | AgentState::Failed)
            && !self.native_child
            && self.active_turn.is_none()
    }

    /// The row's own state group, also used for nested child summaries.
    pub fn group(&self, attention: Option<&Incident>) -> Group {
        if self.native_child {
            return match (self.state, self.activity) {
                (AgentState::Stopped | AgentState::Failed | AgentState::Lost, _) => Group::Stopped,
                (_, Some(NativeChildActivityState::Running)) => Group::Working,
                _ => Group::Idle,
            };
        }
        match self.state {
            AgentState::Waiting | AgentState::Failed | AgentState::Lost | AgentState::Unknown => {
                Group::Attention
            }
            AgentState::Stopped => Group::Stopped,
            _ if attention.is_some() => Group::Attention,
            AgentState::Busy | AgentState::Starting | AgentState::Created => Group::Working,
            AgentState::Idle => Group::Idle,
        }
    }

    /// It works on a turn now. A native child's turn is its observed
    /// activity, not a controlled active turn.
    fn in_turn(&self) -> bool {
        self.active_turn.is_some()
            || (self.activity == Some(NativeChildActivityState::Running)
                && self.state != AgentState::Stopped)
    }

    /// How long the row has been quiet, for its list line: a working
    /// Agent's last progress (the daemon's `last_progress_at`: turns,
    /// messages, tools and requests, `docs/spec/monitoring.md` Liveness),
    /// else the last change of its record.
    pub fn quiet(&self, now_ms: i64) -> Quiet {
        let changed = now_ms.saturating_sub(self.updated_at);
        match (self.in_turn(), self.progress_age_ms) {
            (true, Some(age)) => Quiet::Progress(age),
            (true, None) if self.last_progress_at.is_some() => Quiet::ProgressAgeUnavailable,
            (true, None) => Quiet::NoProgress(changed),
            (false, _) => Quiet::Changed(changed),
        }
    }

    /// What the Agent does, in words: the turn it works on, or how its
    /// last turn ended.
    pub fn operation(&self) -> String {
        let working = self.in_turn();
        let ended = matches!(
            self.state,
            AgentState::Stopped | AgentState::Failed | AgentState::Lost
        );
        match (working, &self.last_outcome) {
            (true, _) => match self.progress_age_ms {
                Some(age) => format!("Working · last progress {} ago", seconds(age)),
                None if self.last_progress_at.is_some() => {
                    "Working · progress age unavailable".to_owned()
                }
                None => "Working · no progress reported yet".to_owned(),
            },
            (false, Some(outcome)) => format!("Last turn {}", outcome_words(outcome)),
            // An open turn cut off by the end has no result; nothing is
            // invented for it.
            (false, None) if ended && self.activity == Some(NativeChildActivityState::Lost) => {
                "Its open turn has no result".to_owned()
            }
            (false, None) if ended || self.activity.is_some() => "No finished turn".to_owned(),
            (false, None) => "No turns yet".to_owned(),
        }
    }
}

/// How long a list row has been quiet ([`MonitorRow::quiet`]), in ms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quiet {
    /// A working Agent's last progress.
    Progress(i64),
    /// The Agent reported progress, but the read could not measure its age.
    ProgressAgeUnavailable,
    /// A working Agent with no progress reported: its record's last change.
    NoProgress(i64),
    /// Any other Agent: its record's last change.
    Changed(i64),
}

impl Quiet {
    /// What the row shows ("2 s", "4 min", "no progress yet").
    pub fn label(self) -> String {
        match self {
            Self::Progress(ms) | Self::Changed(ms) => elapsed_label(ms),
            Self::ProgressAgeUnavailable => "progress age unavailable".to_owned(),
            Self::NoProgress(_) => "no progress yet".to_owned(),
        }
    }

    /// The same in words, for the row's accessible name.
    pub fn words(self) -> String {
        match self {
            Self::Progress(ms) => format!("last progress {} ago", elapsed_label(ms)),
            Self::ProgressAgeUnavailable => "progress age unavailable".to_owned(),
            Self::NoProgress(ms) => {
                format!(
                    "no progress reported yet, changed {} ago",
                    elapsed_label(ms)
                )
            }
            Self::Changed(ms) => format!("changed {} ago", elapsed_label(ms)),
        }
    }
}

/// Exact count for one state (`agent.list` `total`), and how many rows of
/// it are shown.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateCount {
    pub state: AgentState,
    pub total: Option<usize>,
    pub shown: usize,
}

/// One graph point. `cpu_percent` is core-equivalent and `None` when the
/// interval cannot be measured.
#[derive(Clone, Debug, PartialEq)]
pub struct Point {
    pub sampled_at: i64,
    pub cpu_percent: Option<f64>,
    pub rss_bytes: Option<u64>,
    pub partial: bool,
}

#[derive(Clone, Debug, PartialEq)]
struct Sample {
    sampled_at: i64,
    per_process: HashMap<String, u64>,
    identities: HashSet<String>,
    total_cpu: Option<u64>,
}

/// UI-only metric history for one Agent.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Series {
    last: Option<Sample>,
    points: VecDeque<Point>,
}

fn identity_key(record: &eliot_core::ProcessRecord) -> String {
    format!(
        "{}:{}:{}",
        record.identity.host_boot_id, record.identity.pid, record.identity.start_time
    )
}

impl Series {
    /// Add one observation. Returns true only when a new distinct sample
    /// produced a point.
    pub fn observe(
        &mut self,
        stats: &ProcessStatsView,
        processes: &[eliot_core::ProcessRecord],
    ) -> bool {
        let Some(sampled_at) = stats.sampled_at else {
            return false;
        };
        if stats.clock_regressed {
            // Intervals across a clock regression are not measurable.
            self.last = None;
            return false;
        }
        match self.last.as_ref().map(|last| last.sampled_at) {
            // The same cached sample again: no new point.
            Some(last) if sampled_at == last => return false,
            // Time went backwards without a flag: the interval is unusable,
            // so the series restarts with an unknown point, not a freeze.
            Some(last) if sampled_at < last => self.last = None,
            _ => {}
        }
        let mut per_process = HashMap::new();
        if let Some(samples) = stats.samples.as_ref() {
            for sample in samples {
                if let Some(cpu) = sample.cpu_time_ns {
                    per_process.insert(identity_key(&sample.record), cpu);
                }
            }
        }
        let identities: HashSet<String> = match stats.samples.as_ref() {
            Some(samples) => samples
                .iter()
                .map(|sample| identity_key(&sample.record))
                .collect(),
            None => processes.iter().map(identity_key).collect(),
        };
        let sample = Sample {
            sampled_at,
            per_process,
            identities,
            total_cpu: stats.cpu_time_ns,
        };
        let incomplete = stats.complete != Some(true);
        let (cpu_percent, partial) = match self.last.as_ref() {
            Some(previous) => {
                let (percent, changed) = rate(previous, &sample);
                (percent, changed || incomplete)
            }
            None => (None, incomplete),
        };
        self.points.push_back(Point {
            sampled_at,
            cpu_percent,
            rss_bytes: stats.rss_bytes,
            partial,
        });
        while self.points.len() > RING_CAPACITY {
            self.points.pop_front();
        }
        self.last = Some(sample);
        true
    }

    pub fn points(&self) -> &VecDeque<Point> {
        &self.points
    }

    /// The newest `GRAPH_BARS` points for drawing.
    pub fn recent(&self) -> Vec<&Point> {
        let skip = self.points.len().saturating_sub(GRAPH_BARS);
        self.points.iter().skip(skip).collect()
    }
}

/// Core-equivalent CPU percent between two samples of matching processes.
fn rate(previous: &Sample, current: &Sample) -> (Option<f64>, bool) {
    let elapsed_ms = current.sampled_at - previous.sampled_at;
    if elapsed_ms <= 0 {
        return (None, false);
    }
    // A changed process set, or a process whose counter went missing, makes
    // the point partial: only matching identities are differenced.
    let lost_counter = previous.per_process.keys().any(|identity| {
        current.identities.contains(identity) && !current.per_process.contains_key(identity)
    });
    let changed = previous.identities != current.identities || lost_counter;
    let delta_ns: Option<u64> =
        if !current.per_process.is_empty() && !previous.per_process.is_empty() {
            let mut sum = 0_u64;
            let mut common = 0;
            for (identity, cpu) in &current.per_process {
                if let Some(before) = previous.per_process.get(identity)
                    && cpu >= before
                {
                    sum += cpu - before;
                    common += 1;
                }
            }
            (common > 0).then_some(sum)
        } else if !changed && !current.identities.is_empty() {
            // Aggregate counters only across an identical process set.
            match (previous.total_cpu, current.total_cpu) {
                (Some(before), Some(now)) if now >= before => Some(now - before),
                _ => None,
            }
        } else {
            None
        };
    let percent = delta_ns.map(|delta| 100.0 * delta as f64 / (elapsed_ms as f64 * 1e6));
    (percent, changed)
}

/// Which auxiliary reads are still due for a generation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DetailParts {
    usage: bool,
    diagnosis: bool,
    mail: bool,
}

impl DetailParts {
    const ALL: Self = Self {
        usage: true,
        diagnosis: true,
        mail: true,
    };

    fn due(generation: i64, cached: Option<(i64, Self)>) -> Self {
        match cached {
            Some((previous, retry)) if previous == generation => retry,
            _ => Self::ALL,
        }
    }
}

/// One refresh. None means a successful read was reused.
#[derive(Clone, Debug)]
pub struct DetailUpdate {
    agent: AgentGetResponse,
    usage: Option<Result<UsageSummaryResponse, String>>,
    diagnosis: Option<Result<DiagnoseResponse, String>>,
    mail: Option<Result<eliot_core::api::MailInboxResponse, String>>,
}

impl DetailUpdate {
    fn failures(&self) -> DetailParts {
        DetailParts {
            usage: matches!(self.usage, Some(Err(_))),
            diagnosis: matches!(self.diagnosis, Some(Err(_))),
            mail: matches!(self.mail, Some(Err(_))),
        }
    }
}

/// Selected-Agent details for display, including last successful values.
#[derive(Clone, Debug)]
pub struct DetailRead {
    pub agent: AgentGetResponse,
    pub usage: Result<UsageSummaryResponse, String>,
    pub diagnosis: Result<DiagnoseResponse, String>,
    /// The Agent's unread mail (`mail.inbox`; reading marks nothing).
    pub mail: Result<eliot_core::api::MailInboxResponse, String>,
}

/// Last successful reads of the selected Agent and its supplemental data.
#[derive(Clone, Debug)]
pub struct CachedDetail {
    pub read: DetailRead,
    retry: DetailParts,
    identity_ms: i64,
    usage_ms: i64,
    diagnosis_ms: i64,
    mail_ms: i64,
}

impl CachedDetail {
    pub fn oldest_read_ms(&self) -> i64 {
        self.identity_ms
            .min(self.usage_ms)
            .min(self.diagnosis_ms)
            .min(self.mail_ms)
    }
}

/// One attention report as read: its binding, phase and reason.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttentionReport {
    pub reported_at: i64,
    pub agent: String,
    pub generation: i64,
    pub incident_id: String,
    /// `incident` or `recovery`.
    pub phase: String,
    pub reason: String,
    /// A `no_code_progress` report's basis ([`Incident::code_progress_at`]).
    pub code_progress_at: Option<i64>,
}

impl AttentionReport {
    /// The typed report of one `x.user.agent.attention` event (at
    /// `data.data`); `None` for anything else.
    pub fn from_event(event: &eliot_core::Event) -> Option<Self> {
        if event.kind != ATTENTION_KIND {
            return None;
        }
        let report = event.data.get("data")?;
        let text = |key: &str| report.get(key)?.as_str().map(str::to_owned);
        Some(Self {
            reported_at: event.ts,
            agent: text("agent_id").or_else(|| event.agent.clone())?,
            generation: report
                .get("generation")
                .and_then(serde_json::Value::as_i64)
                .or(event.generation)?,
            incident_id: text("incident_id")?,
            phase: text("phase")?,
            reason: text("reason").unwrap_or_default(),
            code_progress_at: report
                .get("code_progress_at")
                .and_then(serde_json::Value::as_i64),
        })
    }
}

/// The attention reports one refresh read and the cursor after them.
#[derive(Clone, Debug)]
pub struct AttentionRead {
    pub reports: Vec<AttentionReport>,
    pub next: i64,
}

/// Everything one refresh read.
#[derive(Clone, Debug)]
pub struct MonitorSnapshot {
    pub groups: Vec<(AgentState, Result<AgentListResponse, String>)>,
    pub counts: Vec<(AgentState, Result<usize, String>)>,
    /// The stopped rows, when this refresh read them.
    pub stopped: Option<Result<AgentListResponse, String>>,
    pub detail: Option<Result<DetailUpdate, String>>,
    /// The Agents tab's tree, when this refresh read it.
    pub tree: Option<(String, Result<AgentListResponse, String>)>,
    /// `swarm why` summaries of the lost or failed generations it read.
    pub losses: Vec<((String, i64), Result<DiagnoseResponse, String>)>,
    pub read_at_ms: i64,
    /// The fleet was read (the Agents page shows); else only Details.
    pub fleet: bool,
    /// The event cursor the next wait starts from.
    pub event_cursor: Option<i64>,
    /// Fleet rows shown without their observation or left out, and why
    /// (the other rows still update).
    pub row_notes: Vec<client::RowNote>,
}

impl MonitorSnapshot {
    /// Whether any read of this refresh failed: the fleet and its counts,
    /// the stopped rows, the task's tree, the
    /// Details (and their usage, diagnosis and mail when read this time)
    /// or a loss diagnosis.
    pub fn failed(&self) -> bool {
        self.groups.iter().any(|(_, page)| page.is_err())
            || self.counts.iter().any(|(_, count)| count.is_err())
            || matches!(self.stopped, Some(Err(_)))
            || matches!(self.tree, Some((_, Err(_))))
            || self.losses.iter().any(|(_, summary)| summary.is_err())
            || match &self.detail {
                Some(Err(_)) => true,
                Some(Ok(read)) => read.failures() != DetailParts::default(),
                None => false,
            }
    }
}

/// One monitor section: its top-level rows (each with its nested
/// children, see [`Tree`]).
#[derive(Clone, Debug)]
pub struct Section<'a> {
    pub group: Group,
    pub rows: Vec<&'a MonitorRow>,
}

/// A stopped row is shown only while recent.
fn visible(row: &MonitorRow, now_ms: i64) -> bool {
    row.state != AgentState::Stopped || now_ms.saturating_sub(row.updated_at) <= RECENT_MS
}

/// The rows shown at one instant: the top-level rows and, under each
/// parent, its children (native subagents and Swarm workers alike), in id
/// order. Built once per render.
pub struct Tree<'a> {
    monitor: &'a Monitor,
    top: Vec<&'a MonitorRow>,
    children: HashMap<&'a str, Vec<&'a MonitorRow>>,
}

impl<'a> Tree<'a> {
    /// The children shown under `parent`.
    pub fn children(&self, parent: &str) -> &[&'a MonitorRow] {
        self.children.get(parent).map_or(&[], Vec::as_slice)
    }

    /// The workers anywhere under `parent` that need attention themselves,
    /// in id order (each Agent once, even if links changed between reads).
    pub fn attention_workers(&self, parent: &str) -> Vec<&'a MonitorRow> {
        let mut found = Vec::new();
        let mut seen: HashSet<&str> = HashSet::from([parent]);
        let mut stack: Vec<&str> = vec![parent];
        while let Some(id) = stack.pop() {
            for child in self.children(id) {
                if !seen.insert(child.id.as_str()) {
                    continue;
                }
                if self.monitor.needs_attention(child) {
                    found.push(*child);
                }
                stack.push(child.id.as_str());
            }
        }
        found.sort_by(|a, b| id_order(&a.id, &b.id));
        found
    }

    /// The sections in order, each with its top-level rows in their own
    /// group: attention by urgency, working, idle and subagents without a
    /// visible parent by id, recently stopped newest first. A parent whose worker
    /// needs attention stays in its own section; its row names the worker
    /// ([`Tree::worker_attention_words`]).
    pub fn sections(&self) -> Vec<Section<'a>> {
        let mut sections: Vec<Section> = [
            Group::Attention,
            Group::Working,
            Group::Idle,
            Group::UnparentedSubagents,
            Group::Stopped,
        ]
        .into_iter()
        .map(|group| Section {
            group,
            rows: Vec::new(),
        })
        .collect();
        for row in &self.top {
            let group = if row.native_child {
                Group::UnparentedSubagents
            } else {
                row.group(self.monitor.incident(row))
            };
            if let Some(section) = sections.iter_mut().find(|section| section.group == group) {
                section.rows.push(row);
            }
        }
        for section in &mut sections {
            match section.group {
                Group::Attention => section.rows.sort_by(|a, b| {
                    attention_rank(a.state)
                        .cmp(&attention_rank(b.state))
                        .then_with(|| id_order(&a.id, &b.id))
                }),
                Group::Stopped => section.rows.sort_by(|a, b| {
                    b.updated_at
                        .cmp(&a.updated_at)
                        .then_with(|| id_order(&a.id, &b.id))
                }),
                Group::Working | Group::Idle | Group::UnparentedSubagents => {
                    section.rows.sort_by(|a, b| id_order(&a.id, &b.id));
                }
            }
        }
        sections
    }

    /// The line under a parent row that opens its children: how many
    /// workers and subagents, then their states ("22 workers · 2 working ·
    /// 20 idle"). Native-only children keep their own words ("2 subagents ·
    /// ended with parent").
    pub fn children_label(&self, parent: &str) -> String {
        let children = self.children(parent);
        let subagents = children.iter().filter(|row| row.native_child).count();
        let workers = children.len() - subagents;
        let plural = |count: usize, one: &str| {
            if count == 1 {
                format!("1 {one}")
            } else {
                format!("{count} {one}s")
            }
        };
        if workers == 0 {
            let ended = children
                .iter()
                .filter(|row| row.state == AgentState::Stopped)
                .count();
            let label = plural(subagents, "subagent");
            return if ended == subagents {
                format!("{label} · ended with parent")
            } else {
                label
            };
        }
        let mut parts = vec![plural(workers, "worker")];
        if subagents > 0 {
            parts.push(plural(subagents, "subagent"));
        }
        let (mut working, mut attention, mut idle, mut stopped) = (0, 0, 0, 0);
        for row in children {
            match row.group(self.monitor.incident(row)) {
                Group::Attention => attention += 1,
                Group::Working => working += 1,
                Group::Idle => idle += 1,
                Group::Stopped => stopped += 1,
                Group::UnparentedSubagents => unreachable!("display-only group"),
            }
        }
        if working + attention + idle > 0 {
            parts.push(live_words(working, attention, idle));
        }
        if stopped > 0 {
            parts.push(format!("{stopped} stopped"));
        }
        parts.join(" · ")
    }

    /// The parent row's attention line when its workers need attention
    /// and it does not itself: the first worker by id, named, with what it
    /// needs ("Waiting for you · worker a59 · Reply with exactly…").
    pub fn worker_attention_words(&self, parent: &str) -> Option<String> {
        let workers = self.attention_workers(parent);
        let first = workers.first()?;
        let words = match self.monitor.incident(first) {
            Some(incident) if !first.ended() && first.state != AgentState::Waiting => {
                attention_words(&incident.reason)
            }
            _ => first.status_words().to_owned(),
        };
        let more = match workers.len() - 1 {
            0 => String::new(),
            count => format!(" and {count} more"),
        };
        Some(format!(
            "{words} · worker {}{more} · {}",
            first.id, first.title
        ))
    }
}

/// A project as the sidebar names it: its section key and display name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectRef {
    pub key: String,
    pub name: String,
}

/// The Agents page's search.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Filter {
    /// The search field's text: a row matches when its title, id, harness,
    /// model or project contains it, case-insensitively (k195 P3-2).
    pub text: String,
}

impl Filter {
    /// Whether `row`, in the project named `project`, matches the search
    /// text (an empty search matches every row).
    pub fn matches_text(&self, row: &MonitorRow, project: &str) -> bool {
        let wanted = self.text.trim().to_lowercase();
        if wanted.is_empty() {
            return true;
        }
        [
            row.title.as_str(),
            row.id.as_str(),
            row.harness.as_str(),
            crate::picker::harness_label(&row.harness),
            row.model.as_deref().unwrap_or_default(),
            project,
        ]
        .iter()
        .any(|field| field.to_lowercase().contains(&wanted))
    }
}

/// Monitor model: rows, counters, open attention reports and per-Agent
/// series.
#[derive(Clone, Debug, Default)]
pub struct Monitor {
    pub rows: Vec<MonitorRow>,
    /// The last stopped rows read (refreshed every `STOPPED_EVERY`).
    pub stopped: Vec<MonitorRow>,
    pub counts: Vec<StateCount>,
    pub series: HashMap<String, Series>,
    /// Open attention reports by Agent and generation.
    pub incidents: HashMap<(String, i64), Incident>,
    /// `swarm why` summary of each lost or failed generation shown: read
    /// once, since the end of a generation does not change.
    pub losses: HashMap<(String, i64), DiagnoseResponse>,
    /// The attention read's cursor (`None` until the first read).
    attention_cursor: Option<i64>,
    attention_request: u64,
    attention_reading: bool,
    attention_error: Option<String>,
    /// A live row left the live states: read the stopped rows next, so a
    /// just-stopped Agent does not vanish until the periodic read.
    pub stopped_due: bool,
    /// The stopped rows were read at least once (a fleet with none reads
    /// them on the cadence, not on every refresh).
    pub stopped_read: bool,
    pub detail: Option<CachedDetail>,
    pub detail_errors: Vec<String>,
    pub read_at_ms: Option<i64>,
    pub errors: Vec<String>,
    /// The last fleet read's rows shown without their observation or left
    /// out, and why: said, not a failed read.
    pub row_notes: Vec<client::RowNote>,
    pub refreshes: u64,
    /// The Agents tab's tree of the open task.
    pub tree: TreeRead,
}

/// The Agents tab's last tree read: the hierarchy root it was read for,
/// its rows, or why it failed (the last rows stay shown meanwhile).
#[derive(Clone, Debug, Default)]
pub struct TreeRead {
    pub root: Option<String>,
    pub rows: Vec<MonitorRow>,
    /// A read for `root` landed (rows or an error).
    pub read: bool,
    pub error: Option<String>,
    /// The tree had more rows than one read carries.
    pub truncated: bool,
    pub read_at_ms: Option<i64>,
}

impl TreeRead {
    /// The Agents the next wait follows: the rows read and the root.
    pub fn agents(&self) -> Vec<String> {
        let mut agents: Vec<String> = self.rows.iter().map(|row| row.id.clone()).collect();
        if let Some(root) = &self.root
            && !agents.contains(root)
        {
            agents.push(root.clone());
        }
        agents
    }

    /// The direct children of `parent`, in creation order.
    pub fn children(&self, parent: &str) -> Vec<&MonitorRow> {
        let mut children: Vec<&MonitorRow> = self
            .rows
            .iter()
            .filter(|row| row.parent.as_deref() == Some(parent))
            .collect();
        children.sort_by(|a, b| id_order(&a.id, &b.id));
        children
    }
}

impl Monitor {
    /// Whether the next refresh reads the stopped rows.
    pub fn wants_stopped(&self) -> bool {
        self.stopped_due || self.refreshes.is_multiple_of(STOPPED_EVERY) || !self.stopped_read
    }

    /// The open attention report of a row's current generation.
    pub fn incident(&self, row: &MonitorRow) -> Option<&Incident> {
        self.incident_of(&row.id, row.generation)
    }

    /// The open attention report of one Agent generation (the sidebar's
    /// rows read the Monitor's reports through this).
    pub fn incident_of(&self, agent: &str, generation: i64) -> Option<&Incident> {
        self.incidents.get(&(agent.to_owned(), generation))
    }

    /// One attention read for all surfaces, independent of any selected Agent.
    pub fn begin_attention_read(&mut self) -> Option<(u64, Option<i64>)> {
        if self.attention_reading {
            return None;
        }
        self.attention_request += 1;
        self.attention_reading = true;
        Some((self.attention_request, self.attention_cursor))
    }

    pub fn stop_attention_read(&mut self) {
        self.attention_reading = false;
    }

    /// A different data directory has different rows, Agent IDs and event sequences.
    pub fn reset_store(&mut self) {
        *self = Self {
            attention_request: self.attention_request,
            ..Self::default()
        };
    }

    /// A cancelled/superseded read cannot advance the cursor or clear a newer read.
    pub fn finish_attention_read(
        &mut self,
        request: u64,
        read: Option<Result<AttentionRead, String>>,
    ) -> bool {
        if !self.attention_reading || request != self.attention_request {
            return false;
        }
        self.stop_attention_read();
        match read {
            Some(Ok(read)) => {
                self.take_attention(read);
                self.attention_error = None;
            }
            Some(Err(error)) => self.attention_error = Some(format!("attention reports: {error}")),
            None => {}
        }
        true
    }

    pub fn read_errors(&self) -> impl Iterator<Item = &str> {
        self.errors
            .iter()
            .chain(self.attention_error.iter())
            .map(String::as_str)
    }

    /// A controlled row that needs the owner itself (its own section would
    /// be Needs attention); an observed native child never does.
    pub fn needs_attention(&self, row: &MonitorRow) -> bool {
        !row.native_child && row.group(self.incident(row)) == Group::Attention
    }

    /// The shown row of one Agent, live or recently stopped.
    pub fn row(&self, id: &str) -> Option<&MonitorRow> {
        self.all_rows().find(|row| row.id == id)
    }

    /// The row's words about why a resumable Agent ended, from its loss
    /// origin as the conversation words it ("Interrupted by a Swarm
    /// restart").
    /// `None` until read, and for rows that did not end that way.
    pub fn loss_words(&self, row: &MonitorRow) -> Option<String> {
        if !row.resumable() {
            return None;
        }
        self.losses
            .get(&(row.id.clone(), row.generation))
            .and_then(diagnosis_line)
    }

    /// Lost or failed generations shown whose loss origin is not read yet,
    /// at most `LOSS_READS` per refresh.
    pub fn loss_reads(&self) -> Vec<(String, i64)> {
        self.all_rows()
            .filter(|row| row.resumable())
            .map(|row| (row.id.clone(), row.generation))
            .filter(|key| !self.losses.contains_key(key))
            .take(LOSS_READS)
            .collect()
    }

    fn visible_generations<'a>(
        rows: impl Iterator<Item = &'a MonitorRow>,
        detail: Option<&'a CachedDetail>,
    ) -> HashMap<&'a str, i64> {
        let mut generations = HashMap::new();
        for (id, generation) in rows
            .map(|row| (row.id.as_str(), row.generation))
            .chain(detail.map(|cached| {
                let agent = &cached.read.agent.agent;
                (agent.id.as_str(), agent.generation)
            }))
        {
            let known = generations.entry(id).or_insert(generation);
            *known = (*known).max(generation);
        }
        generations
    }

    fn retire_older_incidents(&mut self) {
        if !self.incidents.is_empty() {
            let generations = Self::visible_generations(
                self.rows.iter().chain(&self.stopped).chain(&self.tree.rows),
                self.detail.as_ref(),
            );
            self.incidents.retain(|(id, generation), _| {
                generations
                    .get(id.as_str())
                    .is_none_or(|known| known <= generation)
            });
        }
    }

    /// A sidebar read can observe a replacement before the Monitor does.
    /// Keep unmatched reports through the same window used on initial load:
    /// reports can arrive before their row. Never expire a displayed incident.
    pub fn reconcile_incidents<'a>(
        &mut self,
        rows: impl Iterator<Item = (&'a str, i64, AgentState)>,
        monitor_visible: bool,
        now: i64,
    ) {
        if self.incidents.is_empty() {
            return;
        }
        let mut known = if monitor_visible {
            Self::visible_generations(
                self.rows.iter().chain(&self.stopped).chain(&self.tree.rows),
                self.detail.as_ref(),
            )
        } else {
            HashMap::new()
        };
        for (agent, generation, state) in rows {
            let current = known.entry(agent).or_insert(generation);
            *current = (*current).max(generation);
            if state == AgentState::Stopped {
                self.incidents.remove(&(agent.to_owned(), generation));
            }
        }
        self.incidents.retain(|(id, generation), report| {
            let visible = known.get(id.as_str());
            visible.is_none_or(|latest| latest <= generation)
                && (visible == Some(generation)
                    || report.reported_at >= now.saturating_sub(ATTENTION_WINDOW_MS))
        });
    }

    fn take_attention(&mut self, read: AttentionRead) {
        let generations = if read.reports.is_empty() {
            HashMap::new()
        } else {
            Self::visible_generations(
                self.rows.iter().chain(&self.stopped).chain(&self.tree.rows),
                self.detail.as_ref(),
            )
        };
        for report in read.reports {
            let key = (report.agent.clone(), report.generation);
            match report.phase.as_str() {
                "incident" => {
                    if generations
                        .get(report.agent.as_str())
                        .is_some_and(|known| *known > report.generation)
                    {
                        continue;
                    }
                    self.incidents.insert(
                        key,
                        Incident {
                            incident_id: report.incident_id,
                            reported_at: report.reported_at,
                            reason: report.reason,
                            code_progress_at: report.code_progress_at,
                        },
                    );
                }
                "recovery"
                    if self
                        .incidents
                        .get(&key)
                        .is_some_and(|open| open.incident_id == report.incident_id) =>
                {
                    self.incidents.remove(&key);
                }
                _ => {}
            }
        }
        self.attention_cursor = Some(read.next);
    }

    /// Every row shown: the live rows, then the stopped ones not already
    /// listed live.
    fn all_rows(&self) -> impl Iterator<Item = &MonitorRow> {
        let live: HashSet<&str> = self.rows.iter().map(|row| row.id.as_str()).collect();
        self.rows.iter().chain(
            self.stopped
                .iter()
                .filter(move |row| !live.contains(row.id.as_str())),
        )
    }

    /// Who sits under whom among the rows shown at `now_ms`: a child
    /// (native subagent or Swarm worker) nests under its shown parent.
    pub fn tree(&self, now_ms: i64) -> Tree<'_> {
        let rows: Vec<&MonitorRow> = self.all_rows().collect();
        let shown: HashMap<&str, &MonitorRow> = rows
            .iter()
            .filter(|row| visible(row, now_ms))
            .map(|row| (row.id.as_str(), *row))
            .collect();
        let mut tree = Tree {
            monitor: self,
            top: Vec::new(),
            children: HashMap::new(),
        };
        for row in rows {
            let parent = row.parent.as_deref().and_then(|id| shown.get(id));
            // A native child sits under its shown parent, ended or not. A
            // worker does while shown, except a live worker of a stopped
            // parent: it stays at the top, never hidden in Recently stopped.
            let nests = parent.is_some_and(|parent| {
                row.native_child
                    || (visible(row, now_ms)
                        && (row.ended() || parent.state != AgentState::Stopped))
            });
            if let Some(parent) = row.parent.as_deref().filter(|_| nests) {
                tree.children.entry(parent).or_default().push(row);
            } else if visible(row, now_ms)
                // A stopped native child whose parent is not shown ended.
                && !(row.native_child && row.state == AgentState::Stopped)
            {
                tree.top.push(row);
            }
        }
        for children in tree.children.values_mut() {
            children.sort_by(|a, b| id_order(&a.id, &b.id));
        }
        tree
    }

    /// Whether a live state holds more Agents than the bounded read
    /// returned (its `state_totals` count exceeds its rows), including one
    /// with no rows in the page at all: every count is then partial.
    pub fn partial(&self) -> bool {
        self.counts.iter().any(|count| {
            count.state != AgentState::Stopped
                && count.total.is_some_and(|total| total > count.shown)
        })
    }

    pub fn apply(&mut self, snapshot: MonitorSnapshot) {
        if let Some((root, tree)) = snapshot.tree.as_ref() {
            if self.tree.root.as_ref() != Some(root) {
                self.tree = TreeRead {
                    root: Some(root.clone()),
                    ..TreeRead::default()
                };
            }
            self.tree.read = true;
            match tree {
                Ok(page) => {
                    self.tree.rows = page.agents.iter().map(MonitorRow::from_list).collect();
                    self.tree.truncated = page.total > page.agents.len();
                    self.tree.error = None;
                    self.tree.read_at_ms = Some(snapshot.read_at_ms);
                }
                Err(error) => self.tree.error = Some(error.clone()),
            }
        }
        if !snapshot.fleet {
            // Only Details were read: the fleet and stopped rows stay as last read.
            if let Some(detail) = snapshot.detail {
                self.take_detail(detail, snapshot.read_at_ms);
            }
            self.retire_older_incidents();
            return;
        }
        self.refreshes += 1;
        self.errors.clear();
        match snapshot.stopped {
            Some(Ok(page)) => {
                self.stopped = page.agents.iter().map(MonitorRow::from_list).collect();
                self.stopped_due = false;
                self.stopped_read = true;
            }
            Some(Err(error)) => self.errors.push(format!("stopped: {error}")),
            None => {}
        }
        self.take_fleet(&snapshot.groups, &snapshot.counts, snapshot.read_at_ms);
        if snapshot.groups.iter().all(|(_, page)| page.is_ok()) {
            self.row_notes = snapshot.row_notes;
        }
        if let Some(detail) = snapshot.detail {
            self.take_detail(detail, snapshot.read_at_ms);
        }
        self.retire_older_incidents();
        // A failed loss read is retried by a later refresh.
        for (key, summary) in snapshot.losses {
            if let Ok(summary) = summary {
                self.losses.insert(key, summary);
            }
        }
        let shown: HashSet<(String, i64)> = self
            .all_rows()
            .map(|row| (row.id.clone(), row.generation))
            .collect();
        self.losses.retain(|key, _| shown.contains(key));
    }

    fn take_fleet(
        &mut self,
        groups: &[(AgentState, Result<AgentListResponse, String>)],
        totals: &[(AgentState, Result<usize, String>)],
        read_at_ms: i64,
    ) {
        // Rows and counters are projections of one fleet read. Only a
        // successful page replaces them or advances their freshness.
        if let Some(error) = groups
            .iter()
            .find_map(|(_, page)| page.as_ref().err())
            .or_else(|| totals.iter().find_map(|(_, count)| count.as_ref().err()))
        {
            self.errors.push(format!("fleet: {error}"));
            return;
        }
        let mut rows = Vec::new();
        let mut counts = Vec::new();
        for (state, page) in groups
            .iter()
            .filter_map(|(state, page)| Some((state, page.as_ref().ok()?)))
        {
            for row in &page.agents {
                let monitor_row = MonitorRow::from_list(row);
                if let Some(ObservationView::Data(data)) = row.observation.as_ref() {
                    self.series
                        .entry(monitor_row.id.clone())
                        .or_default()
                        .observe(&data.stats, &data.processes);
                }
                rows.push(monitor_row);
            }
            counts.push(StateCount {
                state: *state,
                total: Some(page.total),
                shown: page.agents.len(),
            });
        }
        for (state, total) in totals {
            if let Ok(total) = total {
                counts.push(StateCount {
                    state: *state,
                    total: Some(*total),
                    shown: 0,
                });
            }
        }
        // Keep overlapping model inputs to one row per Agent, under its
        // most urgent state. The fleet RPC itself returns distinct rows.
        rows.sort_by(|a, b| {
            a.id.cmp(&b.id)
                .then_with(|| attention_rank(a.state).cmp(&attention_rank(b.state)))
        });
        rows.dedup_by(|later, kept| later.id == kept.id);
        rows.sort_by(|a, b| {
            attention_rank(a.state)
                .cmp(&attention_rank(b.state))
                .then_with(|| a.id.cmp(&b.id))
        });
        // Series follow the rows; history is pruned only after a complete
        // refresh, so a failed state read does not erase it.
        if self.errors.is_empty() {
            let present: HashSet<&str> = rows.iter().map(|row| row.id.as_str()).collect();
            self.series.retain(|id, _| present.contains(id.as_str()));
        }
        let live: HashSet<&str> = rows.iter().map(|row| row.id.as_str()).collect();
        if self.errors.is_empty() && self.rows.iter().any(|row| !live.contains(row.id.as_str())) {
            self.stopped_due = true;
        }
        self.rows = rows;
        self.counts = counts;
        self.read_at_ms = Some(read_at_ms);
    }

    /// Only reuse successes for this exact selection unless a new read was requested.
    pub fn cached_detail_generation(
        &self,
        selected: Option<&str>,
        force: bool,
    ) -> Option<(i64, DetailParts)> {
        self.detail
            .as_ref()
            .filter(|detail| !force && selected == Some(detail.read.agent.agent.id.as_str()))
            .map(|detail| (detail.read.agent.agent.generation, detail.retry))
    }

    fn take_detail(&mut self, result: Result<DetailUpdate, String>, read_at_ms: i64) {
        self.detail_errors.clear();
        let read = match result {
            Ok(read) => read,
            Err(error) => {
                self.detail_errors.push(error);
                return;
            }
        };
        let identity = &read.agent.agent;
        // Its samples feed the same history as a fleet row's, so Details ›
        // Activity & resources has them without the Agents page.
        if let ObservationView::Data(data) = &read.agent.observation {
            self.series
                .entry(identity.id.clone())
                .or_default()
                .observe(&data.stats, &data.processes);
        }
        let previous = self.detail.take().filter(|last| {
            last.read.agent.agent.id == identity.id
                && last.read.agent.agent.generation == identity.generation
        });
        // Decide what to retry before restoring any older values for display.
        let retry = read.failures();
        let (usage, diagnosis, mail) = previous
            .map(|last| {
                (
                    Some((last.read.usage, last.usage_ms)),
                    Some((last.read.diagnosis, last.diagnosis_ms)),
                    Some((last.read.mail, last.mail_ms)),
                )
            })
            .unwrap_or_default();
        let errors = &mut self.detail_errors;
        let (usage, usage_ms) = merge_detail_part("usage", read.usage, usage, read_at_ms, errors);
        let (diagnosis, diagnosis_ms) =
            merge_detail_part("diagnosis", read.diagnosis, diagnosis, read_at_ms, errors);
        let (mail, mail_ms) = merge_detail_part("mail", read.mail, mail, read_at_ms, errors);
        self.detail = Some(CachedDetail {
            read: DetailRead {
                agent: read.agent,
                usage,
                diagnosis,
                mail,
            },
            retry,
            identity_ms: read_at_ms,
            usage_ms,
            diagnosis_ms,
            mail_ms,
        });
    }
}

fn merge_detail_part<T>(
    name: &str,
    update: Option<Result<T, String>>,
    previous: Option<(Result<T, String>, i64)>,
    now: i64,
    errors: &mut Vec<String>,
) -> (Result<T, String>, i64) {
    match update {
        Some(Ok(value)) => (Ok(value), now),
        Some(Err(error)) => {
            errors.push(format!("{name}: {error}"));
            previous
                .filter(|(value, _)| value.is_ok())
                .unwrap_or((Err(error), now))
        }
        None => previous.expect("only cached Details can skip a read"),
    }
}

/// Agent ids in creation order (`a9` before `a10`).
fn id_order(a: &str, b: &str) -> std::cmp::Ordering {
    (a.len(), a).cmp(&(b.len(), b))
}

type ReadFuture<'a> = Pin<Box<dyn Future<Output = Read> + 'a>>;

enum Read {
    Fleet(Result<(AgentListResponse, Vec<client::RowNote>), String>),
    Stopped(Result<AgentListResponse, String>),
    Detail(Box<Result<DetailUpdate, String>>),
    Tree(String, Result<AgentListResponse, String>),
    Loss((String, i64), Result<DiagnoseResponse, String>),
    Cancelled,
}

async fn read_detail_part<T>(
    due: bool,
    read: impl Future<Output = eliot_core::Result<T>>,
) -> Option<Result<T, String>> {
    if due {
        Some(read.await.map_err(|error| error.to_string()))
    } else {
        None
    }
}

/// The attention reports after `cursor` (or, on the first read, from
/// `ATTENTION_WINDOW_MS` back) toward the current high-water mark, at most
/// `ATTENTION_SCAN_PAGES` reads per refresh. A backlog larger than that
/// continues from where this refresh stopped, so a busy journal never holds
/// a refresh for thousands of calls.
pub async fn read_attention(
    data_dir: &Path,
    cursor: Option<i64>,
    now_ms: i64,
    cancelled: &(dyn Fn() -> bool + Sync),
) -> Result<AttentionRead, String> {
    let filter = eliot_core::api::EventsFilter {
        agents: Vec::new(),
        kinds: vec![ATTENTION_KIND.to_owned()],
        sources: Vec::new(),
    };
    let bounds = client::events_bounds(data_dir, &filter)
        .await
        .map_err(|error| error.to_string())?;
    let from = match cursor {
        // A cursor below the retention floor restarts at the floor.
        Some(cursor) => cursor.max(bounds.pruned_through),
        None => client::seq_before(
            data_dir,
            now_ms - ATTENTION_WINDOW_MS,
            bounds.pruned_through,
            bounds.hi,
            cancelled,
        )
        .await
        .map_err(|error| error.to_string())?,
    };
    let scan = client::scan_events_budgeted(
        data_dir,
        from,
        bounds.hi,
        &filter,
        ATTENTION_SCAN_PAGES,
        cancelled,
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(AttentionRead {
        reports: scan
            .events
            .iter()
            .filter_map(AttentionReport::from_event)
            .collect(),
        next: scan.next,
    })
}

fn list_request(state: AgentState, limit: usize, observations: bool) -> AgentListRequest {
    AgentListRequest {
        limit,
        observations,
        state: Some(state),
        ..AgentListRequest::default()
    }
}

/// The live Agents, archived ones included: archiving hides a task from the
/// sidebar list, not from what is running (the fleet line counts them too).
fn fleet_request() -> AgentListRequest {
    AgentListRequest {
        states: Some(ROW_STATES.to_vec()),
        limit: FLEET_ROWS,
        observations: true,
        archived: eliot_core::api::ArchivedFilter::Include,
        ..Default::default()
    }
}

/// Adapt one fleet page, checked row by row ([`client::list_agents_by_row`]),
/// into the existing model input. Totals keep row/byte truncation visible
/// even when an entire state's rows are outside the page. Stopped rows and
/// attention retain their independent cadence.
fn take_fleet(
    snapshot: &mut MonitorSnapshot,
    page: Result<(AgentListResponse, Vec<client::RowNote>), String>,
) {
    match page {
        Ok((page, notes)) => {
            snapshot.row_notes = notes;
            let totals = page.state_totals.as_ref().expect("validated state totals");
            for state in ROW_STATES {
                let agents: Vec<_> = page
                    .agents
                    .iter()
                    .filter(|row| row.summary.state == state)
                    .take(ROWS_PER_STATE)
                    .cloned()
                    .collect();
                let total = totals
                    .iter()
                    .find(|entry| entry.state == state)
                    .expect("validated state total")
                    .total;
                snapshot.groups.push((
                    state,
                    Ok(AgentListResponse {
                        state_totals: None,
                        next: agents.last().map(|row| row.summary.id.clone()),
                        truncated: agents.len() < total,
                        total,
                        agents,
                    }),
                ));
            }
            for state in COUNT_STATES {
                snapshot.counts.push((
                    state,
                    Ok(totals
                        .iter()
                        .find(|entry| entry.state == state)
                        .expect("validated state total")
                        .total),
                ));
            }
        }
        Err(error) => {
            snapshot.groups.extend(
                ROW_STATES
                    .into_iter()
                    .map(|state| (state, Err(error.clone()))),
            );
            snapshot.counts.extend(
                COUNT_STATES
                    .into_iter()
                    .map(|state| (state, Err(error.clone()))),
            );
        }
    }
}

/// What one refresh reads besides the fixed live set.
#[derive(Clone, Debug, Default)]
pub struct RefreshPlan {
    /// The Agents page shows: read the fleet and (now and then) the stopped rows.
    pub fleet: bool,
    pub selected: Option<String>,
    /// Cached generation and pending retries for `selected`. None forces a full read.
    pub cached_detail_generation: Option<(i64, DetailParts)>,
    pub stopped: bool,
    /// Lost or failed generations whose loss origin to read.
    pub losses: Vec<(String, i64)>,
    /// The hierarchy root whose tree the pane's Agents tab shows.
    pub tree: Option<String>,
}

/// One refresh: the fixed read set, at most `MAX_CONCURRENT_READS` at once.
pub async fn refresh(
    data_dir: &Path,
    plan: RefreshPlan,
    cancelled: &(dyn Fn() -> bool + Sync),
) -> Option<MonitorSnapshot> {
    let read_at_ms = crate::handoff::now_ms();
    let RefreshPlan {
        fleet,
        selected,
        cached_detail_generation,
        stopped,
        losses,
        tree,
    } = plan;
    let mut reads: Vec<ReadFuture<'_>> = Vec::new();
    if fleet && stopped {
        reads.push(Box::pin(async move {
            if cancelled() {
                return Read::Cancelled;
            }
            let request = list_request(AgentState::Stopped, STOPPED_ROWS, false);
            Read::Stopped(
                client::list_agents(data_dir, &request)
                    .await
                    .map_err(|error| error.to_string()),
            )
        }));
    }
    if fleet {
        reads.push(Box::pin(async move {
            if cancelled() {
                return Read::Cancelled;
            }
            Read::Fleet(
                client::list_agents_by_row(data_dir, &fleet_request())
                    .await
                    .map_err(|error| error.to_string()),
            )
        }));
    }
    if let Some(agent) = selected {
        reads.push(Box::pin(async move {
            if cancelled() {
                return Read::Cancelled;
            }
            let read = match client::get_agent(data_dir, &agent).await {
                Ok(read) => read,
                Err(error) => return Read::Detail(Box::new(Err(error.to_string()))),
            };
            let due = DetailParts::due(read.agent.generation, cached_detail_generation);
            if cancelled() {
                return Read::Cancelled;
            }
            let usage = read_detail_part(due.usage, client::usage_summary(data_dir, &agent)).await;
            if cancelled() {
                return Read::Cancelled;
            }
            let diagnosis =
                read_detail_part(due.diagnosis, client::diagnose(data_dir, &agent)).await;
            if cancelled() {
                return Read::Cancelled;
            }
            let mail =
                read_detail_part(due.mail, client::mail_inbox(data_dir, &agent, MAIL_ROWS)).await;
            Read::Detail(Box::new(Ok(DetailUpdate {
                agent: read,
                usage,
                diagnosis,
                mail,
            })))
        }));
    }
    if let Some(root) = tree {
        reads.push(Box::pin(async move {
            if cancelled() {
                return Read::Cancelled;
            }
            let request = AgentListRequest {
                root: Some(root.clone()),
                limit: TREE_ROWS,
                observations: true,
                archived: eliot_core::api::ArchivedFilter::Include,
                ..Default::default()
            };
            Read::Tree(
                root,
                client::list_agents(data_dir, &request)
                    .await
                    .map_err(|error| error.to_string()),
            )
        }));
    }
    for key in losses {
        reads.push(Box::pin(async move {
            if cancelled() {
                return Read::Cancelled;
            }
            let summary = client::diagnose(data_dir, &key.0)
                .await
                .map_err(|error| error.to_string());
            Read::Loss(key, summary)
        }));
    }
    let results: Vec<Read> = futures_util::stream::iter(reads)
        .buffer_unordered(MAX_CONCURRENT_READS)
        .collect()
        .await;
    let mut snapshot = MonitorSnapshot {
        groups: Vec::new(),
        counts: Vec::new(),
        stopped: None,
        detail: None,
        tree: None,
        losses: Vec::new(),
        read_at_ms,
        fleet,
        event_cursor: None,
        row_notes: Vec::new(),
    };
    if cancelled() || results.iter().any(|read| matches!(read, Read::Cancelled)) {
        return None;
    }
    for result in results {
        match result {
            Read::Fleet(page) => take_fleet(&mut snapshot, page),
            Read::Stopped(page) => snapshot.stopped = Some(page),
            Read::Detail(detail) => snapshot.detail = Some(*detail),
            Read::Tree(root, page) => snapshot.tree = Some((root, page)),
            Read::Loss(key, summary) => snapshot.losses.push((key, summary)),
            Read::Cancelled => {}
        }
    }
    snapshot
        .groups
        .sort_by_key(|(state, _)| attention_rank(*state));
    Some(snapshot)
}

/// What one fleet read tells the sidebar: its rows (and the stopped rows
/// read with it), the rows it left out, and the live states whose page it
/// read whole (a listed Agent of such a state that is not among the rows
/// has left it).
#[derive(Clone, Debug)]
pub struct SidebarRows {
    pub rows: Vec<crate::nav::UiAgent>,
    pub left_out: HashSet<String>,
    pub whole: Vec<AgentState>,
}

/// The fleet read's rows for the sidebar, when every part of it was read.
pub fn sidebar_rows(snapshot: &MonitorSnapshot) -> Option<SidebarRows> {
    if !snapshot.fleet || snapshot.groups.iter().any(|(_, page)| page.is_err()) {
        return None;
    }
    let stopped = match &snapshot.stopped {
        Some(Ok(page)) => page.agents.as_slice(),
        _ => &[],
    };
    Some(SidebarRows {
        rows: snapshot
            .groups
            .iter()
            .filter_map(|(_, page)| page.as_ref().ok())
            .flat_map(|page| page.agents.iter())
            .chain(stopped)
            .map(|row| crate::nav::UiAgent::from_summary(&row.summary))
            .collect(),
        left_out: snapshot
            .row_notes
            .iter()
            .filter(|note| !note.kept)
            .map(|note| note.id.clone())
            .collect(),
        whole: snapshot
            .groups
            .iter()
            .filter(|(_, page)| page.as_ref().is_ok_and(|page| !page.truncated))
            .map(|(state, _)| *state)
            .collect(),
    })
}

/// How old cached panel data must be before a panel says when it was
/// read: several missed refreshes, not the one in flight, so a healthy
/// panel never shows the line.
pub const STALE_AFTER_MS: i64 = 5 * PERIOD_MS as i64;

/// "Last read <local date and time>" for a cached read.
pub fn last_read_label(at_ms: i64) -> Option<String> {
    let at = local_zoned(at_ms)?;
    Some(format!("Last read {}", at.strftime("%b %-d, %H:%M:%S")))
}

/// The read-age line under a cached panel. It appears only when the data
/// is old, so routine background refreshes never add, remove or rewrap a
/// line (each one used to shift the whole panel).
pub fn read_status(read_at_ms: Option<i64>, now_ms: i64) -> Option<String> {
    let read = read_at_ms?;
    if now_ms.saturating_sub(read) > STALE_AFTER_MS {
        last_read_label(read)
    } else {
        None
    }
}

#[cfg(test)]
mod monitor_detail_refresh_tests {
    use super::*;
    use serde_json::json;

    fn agent_read(generation: i64) -> AgentGetResponse {
        let mut agent = eliot_core::Agent::new("fixture-agent", "project", "harness", "profile", 0);
        agent.generation = generation;
        let mut response = serde_json::to_value(agent).unwrap();
        response["observation"] =
            serde_json::to_value(ObservationView::unavailable("not_observed")).unwrap();
        response["source_states"] = json!([]);
        serde_json::from_value(response).unwrap()
    }

    fn auxiliary(read: AgentGetResponse) -> DetailUpdate {
        let subtotal = json!({"supplied": 0, "missing": 0, "complete": true});
        let usage = serde_json::from_value(json!({
            "scope": {}, "agents_included": 1, "generations_included": 1,
            "truncated": false, "history_complete": true, "history_reason": "fixture",
            "pruned_through": 0,
            "turns": {
                "turns_counted": 0, "turns_without_usage": 0, "turns_unknown_excluded": 0,
                "turns_running_excluded": 0, "turns_missing": eliot_core::api::TurnCounterMissing::default(),
                "by_scope": []
            },
            "sessions": {
                "snapshots": 0, "generations_without_snapshot": 1,
                "cumulative_tokens": {
                    "input_tokens": subtotal, "output_tokens": subtotal,
                    "cache_read_tokens": subtotal, "cache_write_tokens": subtotal
                },
                "cost_by_unit": [], "snapshots_without_cost": 0,
                "context_occupancy_supplied": 0, "context_capacity_supplied": 0
            }
        })).unwrap();
        DetailUpdate {
            agent: read,
            usage: Some(Ok(usage)),
            diagnosis: Some(Ok(serde_json::from_value(json!({
                "target": "fixture-agent", "summary": "healthy", "steps": []
            }))
            .unwrap())),
            mail: Some(Ok(eliot_core::api::MailInboxResponse {
                deliveries: vec![],
                next: None,
            })),
        }
    }

    fn apply_detail(monitor: &mut Monitor, reply: DetailUpdate, at: i64) {
        monitor.take_detail(Ok(reply), at);
        monitor.retire_older_incidents();
    }

    #[test]
    fn current_detail_retires_only_older_incidents_for_that_agent() {
        fn report(agent: &str, generation: i64, phase: &str) -> AttentionReport {
            AttentionReport {
                reported_at: 0,
                agent: agent.to_owned(),
                generation,
                incident_id: format!("{agent}-{generation}"),
                phase: phase.to_owned(),
                reason: "fixture".to_owned(),
                code_progress_at: None,
            }
        }

        let mut monitor = Monitor::default();
        monitor.take_attention(AttentionRead {
            reports: vec![
                report("fixture-agent", 7, "incident"),
                report("fixture-agent", 8, "incident"),
                report("fixture-agent", 9, "incident"),
                report("another-agent", 4, "incident"),
            ],
            next: 4,
        });
        monitor.take_detail(Err("temporary read failure".to_owned()), 5);
        assert!(monitor.incident_of("fixture-agent", 7).is_some());

        apply_detail(&mut monitor, auxiliary(agent_read(8)), 10);
        assert!(monitor.incident_of("fixture-agent", 7).is_none());
        assert!(monitor.incident_of("fixture-agent", 8).is_some());
        assert!(monitor.incident_of("fixture-agent", 9).is_some());
        assert!(monitor.incident_of("another-agent", 4).is_some());

        monitor.take_attention(AttentionRead {
            reports: vec![
                report("fixture-agent", 7, "incident"),
                report("fixture-agent", 8, "recovery"),
            ],
            next: 6,
        });
        assert!(monitor.incident_of("fixture-agent", 7).is_none());
        assert!(monitor.incident_of("fixture-agent", 8).is_none());
        assert!(monitor.incident_of("fixture-agent", 9).is_some());
        assert!(monitor.incident_of("another-agent", 4).is_some());
        assert_eq!(monitor.attention_cursor, Some(6));
    }

    #[tokio::test]
    async fn selected_detail_reloads_after_generation_change_without_fleet_rows() {
        let mut monitor = Monitor::default();
        let selected = Some("fixture-agent");
        apply_detail(&mut monitor, auxiliary(agent_read(7)), 10);
        assert!(monitor.rows.is_empty());
        let cached = monitor.cached_detail_generation(selected, false);
        assert_eq!(cached, Some((7, DetailParts::default())));
        assert_eq!(monitor.cached_detail_generation(Some("other"), false), None);
        assert_eq!(monitor.cached_detail_generation(selected, true), None);

        assert_eq!(DetailParts::due(8, cached), DetailParts::ALL);
        let mut generation_eight = auxiliary(agent_read(8));
        let mail = generation_eight.mail.take().unwrap().unwrap();
        generation_eight.mail = Some(Err("offline".to_owned()));
        apply_detail(&mut monitor, generation_eight, 20);
        let detail = monitor.detail.as_ref().unwrap();
        assert_eq!(detail.read.agent.agent.generation, 8);
        assert!(detail.read.mail.is_err());
        assert_eq!(monitor.detail_errors, ["mail: offline"]);
        assert_eq!(detail.usage_ms, 20);

        let due = DetailParts::due(8, monitor.cached_detail_generation(selected, false));
        let retry = DetailUpdate {
            agent: agent_read(8),
            usage: read_detail_part(due.usage, async { panic!("usage already succeeded") }).await,
            diagnosis: read_detail_part(due.diagnosis, async {
                panic!("diagnosis already succeeded")
            })
            .await,
            mail: read_detail_part(due.mail, async { Ok(mail) }).await,
        };
        apply_detail(&mut monitor, retry, 30);
        let detail = monitor.detail.as_ref().unwrap();
        assert!(detail.read.mail.is_ok());
        assert!(monitor.detail_errors.is_empty());
        assert_eq!(detail.identity_ms, 30);
        assert_eq!(detail.usage_ms, 20);
        assert_eq!(detail.diagnosis_ms, 20);
        assert_eq!(detail.mail_ms, 30);
        assert_eq!(
            DetailParts::due(8, monitor.cached_detail_generation(selected, false)),
            DetailParts::default()
        );

        // A failed forced read can show the old value, but must still retry.
        let mut forced = auxiliary(agent_read(8));
        forced.usage = Some(Err("timeout".to_owned()));
        apply_detail(&mut monitor, forced, 40);
        let detail = monitor.detail.as_ref().unwrap();
        assert!(detail.read.usage.is_ok());
        assert_eq!(detail.oldest_read_ms(), 20);
        assert_eq!(monitor.detail_errors, ["usage: timeout"]);
        assert_eq!(
            detail.retry,
            DetailParts {
                usage: true,
                ..Default::default()
            }
        );
    }
}

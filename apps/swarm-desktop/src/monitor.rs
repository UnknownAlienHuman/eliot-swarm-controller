//! Swarm monitor: demand-driven rows, honest counters and UI-only metric
//! history, as pure logic plus one bounded refresh read.
//!
//! One refresh reads one bounded multi-state `agent.list` page with joined
//! observations and scoped state totals (and, every `STOPPED_EVERY`
//! refreshes, the stopped rows for Recently stopped) or the pane's task
//! tree (one `agent.list` by hierarchy root). Chat owns the Agent read
//! for Details, including its optional usage, diagnosis and mail. No per-Agent timers,
//! no `agent.stats` per row, at most `MAX_CONCURRENT_READS` reads at once,
//! and only while the monitor is open. A single fleet subscription supplies
//! attention reports to the sidebar and Monitor even with no chat open.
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
use std::sync::Arc;

use eliot_core::api::{
    ATTENTION_EVENT_KIND as ATTENTION_KIND, AgentGetResponse, AgentListRequest, AgentListResponse,
    AgentListRow, DiagnoseRequest, DiagnoseResponse, EventsBoundsRequest, MailInboxRequest,
    ObservationView, ProcessStatsView, UsageSummaryRequest, UsageSummaryResponse, WorkSummaryView,
    stats_coverage_name,
};
use eliot_core::{AgentState, NativeChildActivityState};

use crate::client::{self};

/// A refresh that reads a list (the fleet, the task's tree) starts at least
/// this long after the last one: the sidebar's cadence, so the one list
/// read that feeds both is never more frequent than the sidebar's own.
pub const LIST_PERIOD_MS: u64 = 10_000;
/// While the window is minimized or hidden the reads pause; it is checked
/// this often, locally (no daemon request).
pub const HIDDEN_CHECK_MS: u64 = 500;

/// Rows the Agents tab reads of one task's tree (managers, workers and
/// observed subagents, stopped ones included).
pub const TREE_ROWS: usize = 200;
/// Unread mail deliveries Details › Mail shows.
pub const MAIL_ROWS: usize = 20;

/// How far back the first attention read starts.
pub const ATTENTION_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;
/// UI-only samples kept per Agent series.
pub const RING_CAPACITY: usize = 600;
/// Bars drawn per graph; never more than useful at this width.
pub const GRAPH_BARS: usize = 60;

/// The monitor's sections, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Group {
    Attention,
    Working,
    Idle,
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

    /// The row's status in words from the shared verdict. A native child
    /// reads as its observed activity, and as "Ended with parent" once its
    /// parent's session ended (`ended_with_parent`, `docs/spec/core.md`).
    pub fn status_words(&self) -> &'static str {
        let activity = self.native_child.then_some(self.activity).flatten();
        eliot_core::agent_verdict(self.state, activity).label
    }

    /// The Agent ended (stopped, failed or lost): it has no live process.
    pub fn ended(&self) -> bool {
        matches!(
            eliot_core::agent_verdict(self.state, None).class,
            eliot_core::AgentClass::Stopped
                | eliot_core::AgentClass::Failed
                | eliot_core::AgentClass::Lost
        )
    }

    /// A lost or failed Agent Swarm controls, with no open turn: Resume
    /// starts its next generation.
    pub fn resumable(&self) -> bool {
        matches!(
            eliot_core::agent_verdict(self.state, None).class,
            eliot_core::AgentClass::Lost | eliot_core::AgentClass::Failed
        ) && !self.native_child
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
        match eliot_core::agent_verdict(self.state, None).class {
            eliot_core::AgentClass::Waiting
            | eliot_core::AgentClass::Failed
            | eliot_core::AgentClass::Lost
            | eliot_core::AgentClass::Unknown => Group::Attention,
            eliot_core::AgentClass::Stopped => Group::Stopped,
            _ if attention.is_some() => Group::Attention,
            eliot_core::AgentClass::Working => Group::Working,
            eliot_core::AgentClass::Ready => Group::Idle,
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
    pub agent: Arc<AgentGetResponse>,
    usage: Option<Result<UsageSummaryResponse, String>>,
    diagnosis: Option<Result<DiagnoseResponse, String>>,
    mail: Option<Result<eliot_core::api::MailInboxResponse, String>>,
}

impl DetailUpdate {
    /// The conversation owns the Agent read. Only request auxiliary data
    /// while Details is visible, reusing its successful parts per generation.
    pub async fn read(
        data_dir: &Path,
        agent: AgentGetResponse,
        panel: bool,
        cached: Option<(i64, DetailParts)>,
        diagnose_loss: bool,
    ) -> Self {
        let due = if panel {
            DetailParts::due(agent.agent.generation, cached)
        } else {
            DetailParts::default()
        };
        let id = &agent.agent.id;
        Self {
            usage: read_detail_part(
                due.usage,
                client::call(
                    data_dir,
                    &UsageSummaryRequest {
                        agent: Some(id.clone()),
                        generation: None,
                        project: None,
                        root: None,
                    },
                ),
            )
            .await,
            diagnosis: read_detail_part(
                due.diagnosis || diagnose_loss,
                client::call(data_dir, &DiagnoseRequest { target: id.clone() }),
            )
            .await,
            mail: read_detail_part(
                due.mail,
                client::call(
                    data_dir,
                    &MailInboxRequest {
                        agent: Some(id.clone()),
                        limit: Some(MAIL_ROWS),
                        after: None,
                        wait_ms: 0,
                        thread: None,
                        reply_to: None,
                    },
                ),
            )
            .await,
            agent: Arc::new(agent),
        }
    }

    pub fn diagnosis(&self) -> Option<&DiagnoseResponse> {
        self.diagnosis.as_ref()?.as_ref().ok()
    }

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
    pub agent: Arc<AgentGetResponse>,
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

/// Fleet events are invalidations only. Never infer a Task transition,
/// assignment or Owner choice from a journal payload.
#[derive(Clone, Debug, Default)]
pub struct FleetChanges {
    pub rows: Vec<eliot_core::api::OrgRowChange>,
    pub replaying: bool,
    pub tasks: bool,
    pub projects: bool,
    pub inbox: bool,
}

impl FleetChanges {
    fn from_events(events: &mut [eliot_core::Event]) -> eliot_core::Result<Self> {
        use eliot_core::api::{ORGANIZATION_CHANGED_KIND, OrganizationChangedEvent, discovery};
        let mut changes = Self::default();
        for event in events {
            if event.kind == ORGANIZATION_CHANGED_KIND {
                let change: OrganizationChangedEvent =
                    discovery::decode_reply_payload(&mut event.data).map_err(|_| {
                        eliot_core::Error::new(
                            eliot_core::ErrorCode::InvalidReply,
                            "Malformed organization change",
                        )
                    })?;
                change.validate()?;
                changes.rows.extend(change.rows);
            }
            match event.kind.split('.').next().unwrap_or_default() {
                "task" | "gate" | "check" | "integration" | "attempt" => changes.tasks = true,
                "organization" | "project" | "agent" | "session" => changes.projects = true,
                "turn"
                    if !matches!(
                        event.kind.as_str(),
                        "turn.started" | "turn.completed" | "turn.unknown" | "turn.resolved"
                    ) =>
                {
                    continue;
                }
                "request" | "turn" | "command" | "provider" | "owner" | "goal" | "trigger"
                | "launch" | "handoff" | "auth" | "workspace" | "x" => (),
                _ => continue,
            }
            changes.inbox = true;
        }
        Ok(changes)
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
    /// The Agents tab's tree, when this refresh read it.
    pub tree: Option<(String, Result<AgentListResponse, String>)>,
    pub read_at_ms: i64,
}

impl MonitorSnapshot {
    pub fn failed(&self) -> bool {
        matches!(self.tree, Some((_, Err(_))))
    }
}

/// Monitor model: rows, counters, open attention reports and per-Agent
/// series.
#[derive(Clone, Debug, Default)]
pub struct Monitor {
    pub series: HashMap<String, Series>,
    /// Open attention reports by Agent and generation.
    pub incidents: HashMap<(String, i64), Incident>,
    /// The attention read's cursor (`None` until the first read).
    pub attention_cursor: Option<i64>,
    attention_error: Option<String>,
    pub detail: Option<CachedDetail>,
    pub detail_errors: Vec<String>,
    pub read_at_ms: Option<i64>,
    pub errors: Vec<String>,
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
    /// The open attention report of a row's current generation.
    pub fn incident(&self, row: &MonitorRow) -> Option<&Incident> {
        self.incident_of(&row.id, row.generation)
    }

    /// The open attention report of one Agent generation (the sidebar's
    /// rows read the Monitor's reports through this).
    pub fn incident_of(&self, agent: &str, generation: i64) -> Option<&Incident> {
        self.incidents.get(&(agent.to_owned(), generation))
    }

    pub fn attention_failed(&mut self, error: &eliot_core::Error) {
        if error.code == eliot_core::ErrorCode::HistoryGap {
            // A pruned recovery may have closed any cached incident.
            self.incidents.clear();
            self.attention_cursor = None;
        }
        self.attention_error = Some(format!("attention reports: {error}"));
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
        self.tree.rows.iter().find(|row| row.id == id)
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
            let generations =
                Self::visible_generations(self.tree.rows.iter(), self.detail.as_ref());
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
            Self::visible_generations(self.tree.rows.iter(), self.detail.as_ref())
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

    pub fn take_attention(&mut self, read: AttentionRead) {
        self.attention_error = None;
        let generations = if read.reports.is_empty() {
            HashMap::new()
        } else {
            Self::visible_generations(self.tree.rows.iter(), self.detail.as_ref())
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
        self.retire_older_incidents();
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

    pub fn take_detail(&mut self, result: Result<DetailUpdate, String>, read_at_ms: i64) {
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

/// Seed the fleet cache from the retained window, then subscribe from the
/// last installed page, even if the initial scan exhausted its budget.
/// The chat filter is Agent-scoped and cannot cover other Agents' reports.
pub async fn read_attention(
    data_dir: &Path,
    cursor: Option<i64>,
    replaying: bool,
    now_ms: i64,
    cancelled: &(dyn Fn() -> bool + Sync),
) -> eliot_core::Result<(AttentionRead, FleetChanges)> {
    // Keep the topic filter until the historical scan catches up. Switching
    // sooner could replay an entire fleet's transcripts or hit a higher floor.
    let historical = cursor.is_none() || replaying;
    let mut filter = eliot_core::api::EventsFilter::default();
    if historical {
        filter.kinds.push(ATTENTION_KIND.to_owned());
    }
    let after = match cursor {
        Some(after) => after,
        None => {
            let bounds = client::call(
                data_dir,
                &EventsBoundsRequest {
                    filter: filter.clone(),
                },
            )
            .await?;
            match client::seq_before(
                data_dir,
                now_ms.saturating_sub(ATTENTION_WINDOW_MS),
                bounds.pruned_through,
                bounds.hi,
                cancelled,
            )
            .await
            {
                // The unfiltered time probe may have a higher retention floor
                // than this topic. Scan from the topic's own floor in that case.
                Err(error) if error.code == eliot_core::ErrorCode::HistoryGap => {
                    bounds.pruned_through
                }
                result => result?,
            }
        }
    };
    let mut batch = client::event_batch(data_dir, after, &filter, !historical).await?;
    if batch.lagged {
        // Replay the retained journal from the cache, never the lagged tip.
        batch = client::event_batch(data_dir, after, &filter, false).await?;
    }
    let mut changes = FleetChanges::from_events(&mut batch.events)?;
    changes.replaying = historical && batch.truncated;
    Ok((
        AttentionRead {
            reports: batch
                .events
                .iter()
                .filter_map(AttentionReport::from_event)
                .collect(),
            next: batch.next,
        },
        changes,
    ))
}

/// What one refresh reads besides the fixed live set.
#[derive(Clone, Debug, Default)]
pub struct RefreshPlan {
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
    let tree = match plan.tree {
        Some(root) if !cancelled() => {
            let request = AgentListRequest {
                root: Some(root.clone()),
                limit: TREE_ROWS,
                observations: true,
                archived: eliot_core::api::ArchivedFilter::Include,
                ..Default::default()
            };
            let page = client::call(data_dir, &request)
                .await
                .map_err(|error| error.to_string());
            Some((root, page))
        }
        _ => None,
    };
    (!cancelled()).then_some(MonitorSnapshot { tree, read_at_ms })
}

/// How old cached panel data must be before a panel says when it was
/// read: several missed refreshes, not the one in flight, so a healthy
/// panel never shows the line.
pub const STALE_AFTER_MS: i64 = 2 * crate::live::WAKE_WAIT_MS as i64;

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
            agent: Arc::new(read),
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
        let cached = monitor.cached_detail_generation(selected, false);
        assert_eq!(cached, Some((7, DetailParts::default())));
        assert_eq!(monitor.cached_detail_generation(Some("other"), false), None);
        assert_eq!(monitor.cached_detail_generation(selected, true), None);

        assert_eq!(DetailParts::due(8, cached), DetailParts::ALL);
        let mut generation_eight = auxiliary(agent_read(8));
        crate::state::inert_receipt_recovery(
            &monitor.detail.as_ref().unwrap().read.agent,
            &generation_eight.agent,
        );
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
            agent: Arc::new(agent_read(8)),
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

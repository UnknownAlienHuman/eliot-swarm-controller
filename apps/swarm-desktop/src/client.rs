//! The desktop's one way to the daemon.
//!
//! Screens pass `eliot_core::api` request values to [`call`] (async) or
//! [`load`] (one blocking worker read with its reply mapping); both run on
//! the application's one tokio runtime and through the existing
//! authenticated daemon client, with the same request/response validators
//! the CLI runs. Deserialization alone is not validation. There is no
//! per-method function here: what stays composes more than one call
//! (paging, polling, fan-out, compat fallbacks) or is shared request
//! plumbing. Configuration reads and writes (profiles, projects, rules,
//! scripts) live in [`crate::config_client`], the Settings page's one
//! client module.

use eliot_core::ErrorCode;
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    time::Duration,
};

#[cfg(windows)]
use eliot_core::api::auth_login::{
    MAX_NATIVE_AUTH_HELPER_FRAME_BYTES, NATIVE_AUTH_HELPER_PROTOCOL_VERSION, NativeAuthHelperReply,
    NativeAuthHelperRequest, NativeAuthOperation,
};
use eliot_core::api::{
    AgentListRequest, AgentListResponse, AgentResultRequest, AgentResultResponse, ArchivedFilter,
    ChatOrganizationRequest, ChatOrganizationResponse, Checked, CleanupApplyRequest,
    CleanupApplyResponse, CleanupJobState, CleanupJobStatus, CleanupPlan, CleanupPlanRequest,
    CleanupStatusRequest, CommandGetRequest, DaemonStatusRequest, DaemonStatusResponse,
    DiagnoseRequest, EventsBoundsRequest, EventsFilter, EventsReadRequest, EventsReadResponse,
    EventsSubscribeRequest, EventsSubscribeResponse, GenerationBoundary, LaunchQueueListRequest,
    LaunchQueueView, OrgGroupView,
};
use eliot_core::{Command, Error, Result};
use futures_util::StreamExt;
use serde_json::Value;

use crate::chat::{CHAT_KINDS, InputText, bound_text};

/// Concurrent ordinary reads issued by one worker (the issue's initial cap).
pub const MAX_CONCURRENT_READS: usize = 4;
/// Server-side scan bound per `events.read` call.
const EVENT_SCAN_ROWS: usize = 1_000;
const CLEANUP_STATUS_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Resolve the daemon data directory with the same environment, saved-selection,
/// and platform-default precedence as the CLI.
pub fn data_dir() -> Result<PathBuf> {
    eliot_client::resolve_data_dir(None)
}

/// One fresh mutation id per user action. Callers retain it and pass it back
/// on retry instead of minting a second id.
pub fn new_mutation_id() -> String {
    ulid::Ulid::generate().to_string()
}

/// The application's one tokio runtime, built once and shared by every
/// worker thread's [`block_on`]. It is `Send` and `Sync`: concurrent
/// `block_on` calls from different worker threads each drive their own
/// work on the calling thread.
static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();

fn runtime() -> &'static tokio::runtime::Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("desktop tokio runtime")
    })
}

/// Drive one async daemon call from a non-async UI worker thread, on the
/// application's one runtime.
pub fn block_on<F>(future: F) -> F::Output
where
    F: std::future::Future,
{
    runtime().block_on(future)
}

/// One daemon request from a worker thread: the request's own check, the
/// authenticated call and the reply's check against the request (see
/// [`call`]), then `on_reply` maps the outcome to the worker's return.
/// Screens pass request values; there is no per-method function here.
pub fn load<R, T>(data_dir: &Path, request: R, on_reply: impl FnOnce(Result<R::Reply>) -> T) -> T
where
    R: Checked,
{
    on_reply(block_on(call(data_dir, &request)))
}

/// One daemon call: the request's own check, the authenticated call, and
/// the reply's check against the request. A reply that does not decode as
/// its type or fails its check is [`invalid_reply`]; transport and daemon
/// errors pass through as they are.
pub async fn call<R: Checked>(data_dir: &Path, request: &R) -> Result<R::Reply> {
    eliot_client::client_call_checked(data_dir, request, eliot_client::CheckedReplyShape::Typed)
        .await
        .map_err(|error| match error {
            eliot_client::CheckedCallError::Call(error) => error,
            eliot_client::CheckedCallError::Encode => Error::new(
                ErrorCode::Invalid,
                format!("{} request could not be encoded", R::METHOD),
            ),
            eliot_client::CheckedCallError::Decode(error) => {
                invalid_reply(R::METHOD, &format!("its fields: {error}"))
            }
            eliot_client::CheckedCallError::Reply(error) => {
                invalid_reply(R::METHOD, &error.message)
            }
        })
}

/// The request's own check and the call: the reply as the daemon sent it.
async fn call_raw<R: Checked>(data_dir: &Path, request: &R) -> Result<Value> {
    request.check()?;
    let params = serde_json::to_value(request).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            format!("{} request could not be encoded", R::METHOD),
        )
    })?;
    eliot_client::client_call(data_dir, R::METHOD, params).await
}

/// A fleet row the row-by-row check changed: shown without its observation
/// (`kept`) or left out, and why.
#[derive(Clone, Debug)]
pub struct RowNote {
    pub id: String,
    pub kept: bool,
    pub text: String,
}

/// One `agent.list` page checked row by row, for the Monitor's fleet (#826):
/// the page as a whole (its cursor and totals over the keys of every row
/// sent, `validate_response_page` and `validate_response_state_totals`) must
/// pass, but one row's fault does not discard the others. A row whose
/// observation does not decode or does not belong (`validate_row` passes
/// once the observation is set aside) is kept without it; a row that fails
/// otherwise is left out. Each such row is named in the notes returned.
pub async fn list_agents_by_row(
    data_dir: &Path,
    params: &AgentListRequest,
) -> Result<(AgentListResponse, Vec<RowNote>)> {
    let method = AgentListRequest::METHOD;
    let mut raw = call_raw(data_dir, params).await?;
    let mut notes = Vec::new();
    let mut reply: AgentListResponse =
        match eliot_core::api::discovery::decode_reply(method, &mut raw) {
            Ok(reply) => reply,
            Err(_) => {
                // A row whose observation does not decode loses it; the page
                // is decoded again and anything else that does not decode
                // still fails it.
                if let Some(rows) = raw.get_mut("agents").and_then(Value::as_array_mut) {
                    for row in rows.iter_mut() {
                        if eliot_core::api::discovery::decode_reply_payload::<
                            eliot_core::api::AgentListRow,
                        >(row)
                        .is_err()
                            && let Some(fields) = row.as_object_mut()
                            && fields.remove("observation").is_some()
                        {
                            let id = fields.get("id").and_then(Value::as_str).unwrap_or("?");
                            notes.push(RowNote {
                                id: id.to_owned(),
                                kept: true,
                                text: format!("{id}: its observation did not decode"),
                            });
                        }
                    }
                }
                eliot_core::api::discovery::decode_reply(method, &mut raw)
                    .map_err(|error| invalid_reply(method, &format!("its fields: {error}")))?
            }
        };
    let keys: Vec<(String, i64)> = reply
        .agents
        .iter()
        .map(|row| (row.summary.id.clone(), row.summary.updated_at))
        .collect();
    params
        .validate_response_page(&reply, &keys)
        .and_then(|()| params.validate_response_state_totals(&reply))
        .map_err(|error| invalid_reply(method, &error.message))?;
    let mut kept = Vec::with_capacity(reply.agents.len());
    for (index, mut row) in std::mem::take(&mut reply.agents).into_iter().enumerate() {
        let Err(error) = params.validate_row(&row, index) else {
            kept.push(row);
            continue;
        };
        // The same check with the observation the row carries: when that
        // passes, the observation was the row's only fault.
        let without = AgentListRequest {
            observations: row.observation.is_some(),
            ..params.clone()
        };
        if without.validate_row(&row, index).is_ok() {
            row.observation = None;
            notes.push(RowNote {
                id: row.summary.id.clone(),
                kept: true,
                text: format!(
                    "{}: shown without its observation ({})",
                    row.summary.id, error.message
                ),
            });
            kept.push(row);
        } else {
            notes.push(RowNote {
                id: row.summary.id.clone(),
                kept: false,
                text: format!("{}: left out ({})", row.summary.id, error.message),
            });
        }
    }
    reply.agents = kept;
    Ok((reply, notes))
}

/// A daemon reply that does not match what was asked (`what`): its own code
/// ([`ErrorCode::InvalidReply`]), so a read shows it instead of retrying,
/// and a mutation keeps its id (its outcome is unknown: a retry reads back
/// instead of acting again, see [`crate::state::uncertain`]).
pub fn invalid_reply(method: &str, what: &str) -> Error {
    Error::new(
        ErrorCode::InvalidReply,
        format!("Swarm's {method} reply did not match the request: {what}"),
    )
}

/// One owned input text, bound the way every submitter bounds it: never
/// blank, never over `max_bytes`.
pub fn check_text(text: &str, max_bytes: usize) -> Result<()> {
    if text.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "input text must not be blank",
        ));
    }
    if text.len() > max_bytes {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("input text exceeds the {} KiB limit", max_bytes / 1024),
        ));
    }
    Ok(())
}

/// Follow progress pages until there is a review the caller can show or use.
pub async fn cleanup_plan_page(
    data_dir: &Path,
    mut request: CleanupPlanRequest,
    accept: impl Fn(&CleanupPlan) -> bool,
) -> Result<CleanupPlan> {
    let mut cursors: HashSet<_> = request.continuation.iter().cloned().collect();
    loop {
        let page: CleanupPlan =
            eliot_client::client_call_typed(data_dir, "cleanup.plan", &request).await?;
        let Some(next) = page.continuation.as_ref().filter(|_| !accept(&page)) else {
            return Ok(page);
        };
        if !cursors.insert(next.clone()) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Cleanup review did not advance",
            ));
        }
        request.continuation = Some(next.clone());
    }
}

/// Apply one reviewed cleanup page and, when the daemon reports an async job,
/// wait for its terminal status under the original mutation ID.
pub async fn cleanup_apply_and_wait(
    data_dir: &Path,
    request: &CleanupApplyRequest,
) -> Result<(CleanupApplyResponse, Option<String>)> {
    let initial: CleanupApplyResponse =
        eliot_client::client_call_typed(data_dir, "cleanup.apply", request).await?;
    let Some(initial_state) = initial.state.as_ref() else {
        // An older daemon returned only the settled response fields.
        return Ok((initial, None));
    };

    let status_request = CleanupStatusRequest {
        id: request.id.clone(),
    };
    let mut wait = matches!(initial_state, CleanupJobState::Running);
    loop {
        if wait {
            tokio::time::sleep_until(tokio::time::Instant::now() + CLEANUP_STATUS_POLL_INTERVAL)
                .await;
        }
        let status: CleanupJobStatus =
            eliot_client::client_call_typed(data_dir, "cleanup.status", &status_request)
                .await
                .map_err(|error| {
                    Error::new(
                        ErrorCode::Unknown,
                        format!("cleanup status unavailable: {}", error.user_message()),
                    )
                })?;
        if status.id != request.id {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "cleanup status returned a different job ID",
            ));
        }
        if status.state == CleanupJobState::Running {
            wait = true;
            continue;
        }
        let mut apply = status
            .apply
            .filter(|apply| apply.plan_id == request.plan_id)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "terminal cleanup job has no matching plan result",
                )
            })?;
        apply.state = Some(status.state);
        let notice = match status.state {
            CleanupJobState::Failed => Some("Cleanup failed"),
            CleanupJobState::Interrupted => Some("Cleanup interrupted"),
            _ => None,
        };
        return Ok((
            apply,
            notice.map(|notice| match status.reason {
                Some(reason) => format!("{notice} ({reason})"),
                None => notice.to_owned(),
            }),
        ));
    }
}

/// A validated daemon status snapshot for the Worktrees cleanup surface.
pub async fn daemon_status(data_dir: &Path) -> Result<DaemonStatusResponse> {
    for request in [
        DaemonStatusRequest {
            disk_usage_scan_window: true,
            ..Default::default()
        },
        DaemonStatusRequest {
            disk_usage_freshness: true,
            ..Default::default()
        },
    ] {
        match call(data_dir, &request).await {
            Err(error) if lacks_disk_usage_freshness(&error) => {}
            result => return result,
        }
    }
    call(data_dir, &DaemonStatusRequest::default()).await
}

fn lacks_disk_usage_freshness(error: &Error) -> bool {
    error.code == ErrorCode::Invalid
        && error
            .details
            .as_deref()
            .is_some_and(|details| details.field == "params.<unknown-field>")
}

/// Why a submitted input did not start, or `None` while its command is
/// still pending or went through. A rejected or failed command is definite
/// (Retry may submit again); `unknown` is not, and neither is a pending
/// input of an Agent that has ended. A cancelled input fell with its
/// Agent's start, so the Agent's `why` explains it, and it is definite only
/// when that `why` was read and does not leave the start's own outcome
/// uncertain: Retry of a launch starts a new task, which must not run
/// beside a start that may have happened.
pub async fn input_failure(
    data_dir: &Path,
    agent: &str,
    command: &str,
    agent_ended: bool,
) -> Result<Option<crate::chat::InputFailure>> {
    use eliot_core::CommandState;
    let read = read_command(data_dir, command).await?;
    let (definite, target) = match read.state {
        CommandState::Rejected | CommandState::Failed => (true, command),
        // Definite once the Agent's `why` below rules out an uncertain start.
        CommandState::Cancelled => (false, agent),
        CommandState::Unknown => (false, command),
        CommandState::Accepted | CommandState::Queued if agent_ended => (false, agent),
        _ => return Ok(None),
    };
    let field = |name: &str| {
        read.outcome
            .as_ref()
            .and_then(|outcome| outcome.get(name))
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    let mut failure = crate::chat::InputFailure {
        code: field("reason")
            .or_else(|| field("code"))
            .unwrap_or_else(|| {
                match read.state {
                    CommandState::Rejected => "rejected",
                    CommandState::Failed => "failed",
                    CommandState::Cancelled => "cancelled",
                    _ => "unknown",
                }
                .to_owned()
            }),
        message: field("message").unwrap_or_default(),
        origin: field("origin").unwrap_or_else(|| "unknown".to_owned()),
        definite,
    };
    let diagnosis = DiagnoseRequest {
        target: target.to_owned(),
    };
    if let Ok(reply) = call(data_dir, &diagnosis).await
        && let Some(step) = eliot_core::api::diagnosis_reason(&reply.steps)
    {
        if read.state == CommandState::Cancelled {
            failure.definite = !(step.kind == "command"
                && step.code.as_deref().is_some_and(|code| {
                    eliot_core::ErrorCode::decode_wire(code)
                        .is_none_or(|code| crate::state::uncertain_code(&code))
                }));
        }
        if let Some(code) = &step.code {
            failure.code.clone_from(code);
        }
        if let Some(message) = &step.message {
            failure.message.clone_from(message);
        }
        if let Some(origin) = &step.origin {
            failure.origin.clone_from(origin);
        }
    }
    Ok(Some(failure))
}

#[derive(Clone, Debug)]
pub struct TranscriptResults {
    pub generation: i64,
    pub turns: Vec<eliot_core::Turn>,
    pub has_older: bool,
    /// Where each generation in the window came from (`generation_boundaries`
    /// of every page read).
    pub boundaries: Vec<GenerationBoundary>,
}

/// Read a bounded window of the Agent's retained turns across generations.
pub async fn agent_results(
    data_dir: &Path,
    agent: &str,
    limit: usize,
) -> Result<TranscriptResults> {
    let mut params = AgentResultRequest::new(agent);
    params.limit = limit;
    let first = call(data_dir, &params).await?;
    let mut turns = first.turns;
    let mut next = first.next;
    let mut boundaries = first.generation_boundaries;
    while turns.len() < limit {
        let Some(before) = next.take() else { break };
        params.before = Some(before);
        params.limit = limit - turns.len();
        let page: AgentResultResponse = call(data_dir, &params).await?;
        if page.generation != first.generation || (page.turns.is_empty() && page.next.is_some()) {
            return Err(Error::new(
                ErrorCode::Unknown,
                "result window changed while paging",
            ));
        }
        turns.extend(page.turns);
        boundaries.extend(page.generation_boundaries);
        next = page.next;
    }
    Ok(TranscriptResults {
        generation: first.generation,
        turns,
        has_older: next.is_some(),
        boundaries,
    })
}

/// Filter for one conversation: its Agent and the kinds the view consumes,
/// so the feed never carries the tool/token traffic of the whole fleet.
pub fn chat_filter(agent: &str) -> EventsFilter {
    EventsFilter {
        agents: vec![agent.to_owned()],
        kinds: CHAT_KINDS.iter().map(|kind| (*kind).to_owned()).collect(),
        sources: Vec::new(),
    }
}

/// One validated `events.read` page strictly after `after`, shared by the
/// event compositions below.
async fn events_read(
    data_dir: &Path,
    after: i64,
    limit: usize,
    filter: &EventsFilter,
) -> Result<EventsReadResponse> {
    let params = EventsReadRequest {
        after,
        limit,
        filter: filter.clone(),
    };
    call(data_dir, &params).await
}

/// One live step for a filtered projection. Only the returned scan cursor
/// may be committed with the rows. Dropping this future drops the whole step.
#[expect(
    clippy::disallowed_methods,
    reason = "Coalesce a bounded event burst before waking the UI."
)]
pub async fn event_batch(
    data_dir: &Path,
    after: i64,
    filter: &EventsFilter,
    wake: bool,
) -> Result<EventsSubscribeResponse> {
    use crate::live::{COALESCE_MS, DRAIN_LIMIT, DRAIN_PAGES, WAKE_WAIT_MS};

    let mut batch = if wake {
        // Long-poll for the first event, waiting at most `WAKE_WAIT_MS`:
        // the reply's `next` is the cursor to wait from next.
        let page = call(
            data_dir,
            &EventsSubscribeRequest {
                after,
                limit: 1,
                wait_ms: WAKE_WAIT_MS,
                filter: filter.clone(),
            },
        )
        .await?;
        if page.lagged || (page.events.is_empty() && !page.truncated) {
            return Ok(page);
        }
        tokio::time::sleep(Duration::from_millis(COALESCE_MS)).await;
        page
    } else {
        EventsSubscribeResponse {
            events: Vec::new(),
            next: after,
            high_water: after,
            truncated: true,
            lagged: false,
        }
    };
    for _ in 0..DRAIN_PAGES {
        let page = events_read(data_dir, batch.next, DRAIN_LIMIT, filter).await?;
        let advanced = page.next > batch.next;
        batch.events.extend(page.events);
        batch.next = page.next;
        batch.high_water = page.high_water;
        batch.truncated = page.truncated;
        if !advanced || !batch.truncated {
            break;
        }
    }
    Ok(batch)
}

/// What a budgeted scan read and where it stopped.
#[derive(Debug)]
pub struct EventScan {
    pub events: Vec<eliot_core::Event>,
    /// The cursor to resume from: `through` once the window is complete,
    /// otherwise the last page's `next`.
    pub next: i64,
}

/// Scan `(from, through]` with at most `max_pages` `events.read` calls
/// (each returns at most `EVENT_SCAN_ROWS` rows), checking `cancelled`
/// before every call. A scan that runs out of budget or is cancelled stops
/// at the last page read; the caller resumes from `next`.
pub async fn scan_events_budgeted(
    data_dir: &Path,
    from: i64,
    through: i64,
    filter: &EventsFilter,
    max_pages: usize,
    cancelled: &(dyn Fn() -> bool + Sync),
) -> Result<EventScan> {
    scan_pages(from, through, max_pages, cancelled, |after| {
        events_read(data_dir, after, EVENT_SCAN_ROWS, filter)
    })
    .await
}

async fn scan_pages<F, Fut>(
    from: i64,
    through: i64,
    max_pages: usize,
    cancelled: &(dyn Fn() -> bool + Sync),
    mut read: F,
) -> Result<EventScan>
where
    F: FnMut(i64) -> Fut,
    Fut: std::future::Future<Output = Result<EventsReadResponse>>,
{
    let mut after = from;
    let mut events = Vec::new();
    let mut pages = 0;
    while after < through && pages < max_pages && !cancelled() {
        let page = read(after).await?;
        pages += 1;
        events.extend(page.events.into_iter().filter(|event| event.seq <= through));
        if page.next <= after || !page.truncated {
            after = through;
            break;
        }
        after = page.next;
    }
    Ok(EventScan {
        events,
        next: after.min(through),
    })
}

/// Exclusive journal cursor just before the first retained event committed
/// at or after `at_ms`, by binary search over single-row unfiltered reads
/// (about log2 of the journal length). Commit timestamps follow sequence
/// order closely; callers keep a margin below the result.
pub async fn seq_before(
    data_dir: &Path,
    at_ms: i64,
    floor: i64,
    high: i64,
    cancelled: &(dyn Fn() -> bool + Sync),
) -> Result<i64> {
    let everything = EventsFilter::default();
    let (mut low, mut high) = (floor, high);
    while low < high && !cancelled() {
        let mid = low + (high - low) / 2;
        let page = events_read(data_dir, mid, 1, &everything).await?;
        match page.events.first() {
            Some(event) if event.ts < at_ms => low = event.seq.max(mid + 1),
            Some(_) => high = mid,
            None => high = mid,
        }
    }
    Ok(low)
}

/// Input texts of retained commands, at most `MAX_CONCURRENT_READS` at once.
/// A failed read is reported per command, never retried as a new action.
/// An inline mail notice reads back redacted (`command.get`), so its mails
/// come from `agent`'s own `deliveries` (read-only `mail.read`): those whose
/// `presentation_command` is that notice.
pub async fn input_texts(
    data_dir: &Path,
    agent: &str,
    commands: Vec<String>,
    deliveries: &[String],
) -> Vec<(String, InputText)> {
    let reads: Vec<(String, Result<Command>)> = futures_util::stream::iter(commands)
        .map(|command| async move {
            let read = read_command(data_dir, &command).await;
            (command, read)
        })
        .buffer_unordered(MAX_CONCURRENT_READS)
        .collect()
        .await;
    let redacted = reads
        .iter()
        .any(|(_, read)| read.as_ref().is_ok_and(redacted_mail));
    let mail: Vec<eliot_core::api::MailDelivery> = if redacted {
        futures_util::stream::iter(deliveries)
            // One delivery of the mailbox (`mail.read`, read-only; the
            // Owner names the mailbox).
            .map(|delivery| async move {
                let request = eliot_core::api::MailReadRequest {
                    agent: Some(agent.to_owned()),
                    delivery_id: (*delivery).clone(),
                };
                let read: eliot_core::api::MailDelivery = call(data_dir, &request).await?;
                Ok::<_, Error>(read)
            })
            .buffer_unordered(MAX_CONCURRENT_READS)
            .filter_map(|read| async move { read.ok() })
            .collect()
            .await
    } else {
        Vec::new()
    };
    reads
        .into_iter()
        .map(|(command, read)| {
            let text = match read {
                Ok(read) if redacted_mail(&read) => {
                    InputText::Inserted(crate::chat::presented_mail(&mail, &read.id))
                }
                Ok(read) => input_text(&read),
                Err(error) => InputText::Unavailable(error.to_string()),
            };
            (command, text)
        })
        .collect()
}

/// A mail notice whose text the daemon redacts on read (`redacted: true`).
fn redacted_mail(read: &Command) -> bool {
    read.args.get("notice_kind").and_then(Value::as_str) == Some("mail")
        && read.args.get("redacted").and_then(Value::as_bool) == Some(true)
}

/// What a retained command put in front of the model: a Swarm note
/// (`inject`), Swarm's mail notice (`send` with `notice_kind = "mail"`) or
/// background-process wake delivery, both split into Swarm notes and owner mail, else the
/// owner's own text.
fn input_text(read: &Command) -> InputText {
    let Some(text) = read.args.get("text").and_then(Value::as_str) else {
        return InputText::Unavailable("the command carries no text".to_owned());
    };
    let text = bound_text(text);
    if read.verb == "inject" {
        return InputText::Note {
            principal: read.principal.clone(),
            text,
            turn: read.turn_id.clone(),
        };
    }
    if read.args.get("notice_kind").and_then(Value::as_str) == Some("mail") {
        return InputText::Inserted(crate::chat::mail_blocks(&text));
    }
    if read.principal == eliot_core::BACKGROUND_WAKE_PRINCIPAL
        && let Some((_, rest)) = text.split_once('\n')
        && crate::chat::unfence(rest) != rest
    {
        return InputText::Inserted(vec![crate::chat::framed(&text)]);
    }
    InputText::Loaded(text)
}

pub async fn sidebar_status(data_dir: &Path) -> Result<eliot_core::api::DaemonSidebarResponse> {
    use eliot_core::api::{DaemonSidebarRequest, DaemonSidebarResponse, ProfileCommandIssue};

    let request = DaemonSidebarRequest::default();
    let status: DaemonSidebarResponse =
        match eliot_client::client_call_typed(data_dir, "daemon.sidebar", &request).await {
            Err(error)
                if error.code == ErrorCode::Unsupported
                    && error.message.starts_with("Method unavailable.") =>
            {
                let status = call(data_dir, &DaemonStatusRequest::default()).await?;
                DaemonSidebarResponse {
                    owner_inbox: status.owner_inbox,
                    profile_command_issues: status.profile_command_issues,
                    queued_commands_count: status.queued_commands_count,
                }
            }
            result => result?,
        };
    ProfileCommandIssue::validate_list(&status.profile_command_issues)?;
    Ok(status)
}

/// One Owner assignment mutation: `project.assignment.claim` (a named
/// manager at the revision shown), `.launch` (a manager on an approved
/// profile) or `.release` (at the epoch shown). The same request (id
/// included) reads the retained outcome back.
pub enum AssignmentChange {
    Claim(eliot_core::api::ProjectAssignmentClaimRequest),
    Launch(eliot_core::api::ProjectAssignmentLaunchRequest),
    Release(eliot_core::api::ProjectAssignmentReleaseRequest),
}

pub async fn assignment_change(
    data_dir: &Path,
    change: &AssignmentChange,
) -> Result<eliot_core::api::ProjectAssignmentResult> {
    let (method, project, reply) = match change {
        AssignmentChange::Claim(request) => {
            request.validate()?;
            (
                "project.assignment.claim",
                &request.project,
                eliot_client::client_call_typed(data_dir, "project.assignment.claim", request)
                    .await,
            )
        }
        AssignmentChange::Launch(request) => {
            request.validate()?;
            (
                "project.assignment.launch",
                &request.project,
                eliot_client::client_call_typed(data_dir, "project.assignment.launch", request)
                    .await,
            )
        }
        AssignmentChange::Release(request) => {
            request.validate()?;
            (
                "project.assignment.release",
                &request.project,
                eliot_client::client_call_typed(data_dir, "project.assignment.release", request)
                    .await,
            )
        }
    };
    let reply: eliot_core::api::ProjectAssignmentResult = reply?;
    if &reply.assignment.project != project {
        return Err(invalid_reply(method, "it names another project"));
    }
    Ok(reply)
}

/// Exchange one request with the installed sibling in this desktop's environment.
#[cfg(windows)]
pub(crate) async fn native_auth_helper(
    data_dir: &Path,
    harness: &str,
    operation: NativeAuthOperation,
) -> Result<NativeAuthHelperReply> {
    let request = NativeAuthHelperRequest {
        protocol_version: NATIVE_AUTH_HELPER_PROTOCOL_VERSION,
        harness: harness.to_owned(),
        operation,
        data_dir: data_dir.to_owned(),
    };
    let timeout = match operation {
        NativeAuthOperation::ResolveLogin => Duration::from_secs(5),
        NativeAuthOperation::Probe => Duration::from_secs(30),
    };
    let reply = eliot_client::process::sibling_helper(
        "native-auth-helper",
        &request,
        MAX_NATIVE_AUTH_HELPER_FRAME_BYTES,
        timeout,
    )
    .await?;
    if let NativeAuthHelperReply::Error { error } = reply {
        return Err(error);
    }
    let version = match (&reply, operation) {
        (
            NativeAuthHelperReply::ResolveLogin {
                protocol_version, ..
            },
            NativeAuthOperation::ResolveLogin,
        )
        | (
            NativeAuthHelperReply::Probe {
                protocol_version, ..
            },
            NativeAuthOperation::Probe,
        ) => *protocol_version,
        _ => {
            return Err(Error::new(
                ErrorCode::InvalidReply,
                "native auth helper returned a different operation",
            ));
        }
    };
    if version != request.protocol_version {
        return Err(Error::new(
            ErrorCode::UnsupportedProtocolVersion,
            "native auth helper reply version differs from the request",
        ));
    }
    Ok(reply)
}

/// One retained command with its admitted args and state, shared by the
/// readback compositions.
async fn read_command(data_dir: &Path, id: &str) -> Result<Command> {
    let params = CommandGetRequest::new(id);
    let command: Command = call(data_dir, &params).await?;
    Ok(command)
}

/// What a launch freezes: a stored profile, or the Owner ad-hoc snapshot
/// of one harness with optional model/effort (absent = native default) and
/// access level (`ask`/`auto`/`full`; absent = the harness's safe defaults).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LaunchTarget {
    /// No profile: the daemon's routing chooses at admission (role default).
    Routed,
    Profile(String),
    Adhoc {
        harness: String,
        model: Option<String>,
        effort: Option<String>,
        access: Option<String>,
    },
}

/// Where a new task runs: a project checkout or folder, or a chat without a
/// project (`chat: true` and no workspace: the daemon creates the chat's
/// private directory under `chats_root`, per the k92 launch contract).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LaunchPlace {
    Workspace(String),
    /// The workspace, in a new worktree prepared for this task (`worktree`
    /// with an empty value: the daemon names the standard branch).
    Worktree(String),
    Chat,
}

/// A launch's Owner Goal fields (`args.goal`): a partial Goal object whose
/// fields override the project policy's Goal one by one (`docs/spec/api.md`,
/// Command admission).
pub type LaunchGoal = serde_json::Map<String, Value>;

/// Most `chat.organization` group pages, `launch.queue` pages and
/// `organization.changed` event pages one sidebar refresh reads; the daemon
/// pages at 1,000 groups.
const ORGANIZATION_PAGES: usize = 8;

/// Every `chat.organization` group (projects first, the no-project bucket
/// last) with its header and exact totals, page by page, under the
/// sidebar's archived filter. The fleet subscription supplies row changes.
pub async fn chat_organization(
    data_dir: &Path,
    archived: ArchivedFilter,
) -> Result<Vec<OrgGroupView>> {
    let mut groups = Vec::new();
    let mut after = None;
    for _ in 0..ORGANIZATION_PAGES {
        let request = ChatOrganizationRequest {
            project: None,
            after: after.take(),
            archived,
            // The headers count from the listed rows (k205), so a search
            // reads every group as it is.
            query: None,
        };
        let reply: ChatOrganizationResponse = call(data_dir, &request).await?;
        groups.extend(reply.groups);
        if !reply.groups_truncated {
            return Ok(groups);
        }
        after = reply.next_after;
    }
    Err(Error::new(
        ErrorCode::Unavailable,
        "more project groups than one sidebar read pages",
    ))
}

/// Read interactive launch intents and their wait reasons across queue pages.
pub async fn launch_queue(data_dir: &Path) -> Result<LaunchQueueView> {
    let mut interactive = Vec::new();
    let mut after = None;
    for _ in 0..ORGANIZATION_PAGES {
        let request = LaunchQueueListRequest {
            project: None,
            after: after.take(),
        };
        request.validate()?;
        let reply: LaunchQueueView =
            eliot_client::client_call_typed(data_dir, "launch.queue", &request).await?;
        interactive.extend(reply.interactive);
        match reply.next_after {
            Some(cursor) => after = Some(cursor),
            None => {
                return Ok(LaunchQueueView {
                    interactive,
                    assignments: Vec::new(),
                    next_after: None,
                });
            }
        }
    }
    Ok(LaunchQueueView {
        interactive,
        assignments: Vec::new(),
        next_after: after,
    })
}

/// Most SENDs one handoff dialog reads for an Agent (newest first kept).
pub const MAX_LISTED_SENDS: usize = 200;

/// SENDs admitted for `agent`, oldest first, newest `MAX_LISTED_SENDS`,
/// read from its retained admission events and then `command.get`, plus how
/// many older ones were not read; the caller keeps the plain ones of its
/// bound generation.
pub async fn agent_sends(data_dir: &Path, agent: &str) -> Result<(Vec<Command>, usize)> {
    let filter = EventsFilter {
        agents: vec![agent.to_owned()],
        kinds: crate::handoff::ADMISSION_KINDS.map(str::to_owned).to_vec(),
        sources: Vec::new(),
    };
    // Retention floor and committed high-water: the snapshot cursor.
    let bounds = call(
        data_dir,
        &EventsBoundsRequest {
            filter: filter.clone(),
        },
    )
    .await?;
    // Every event to the high-water; an agent filter keeps the work to
    // that Agent's own rows (the daemon reads them through its agent index).
    let events = scan_pages(
        bounds.pruned_through,
        bounds.hi,
        usize::MAX,
        &|| false,
        |after| events_read(data_dir, after, EVENT_SCAN_ROWS, &filter),
    )
    .await?
    .events;
    let mut ids = crate::handoff::send_ids(&events, agent);
    let omitted = ids.len().saturating_sub(MAX_LISTED_SENDS);
    ids.drain(..omitted);
    let reads: Vec<Result<Command>> = futures_util::stream::iter(ids)
        .map(|id| async move { read_command(data_dir, &id).await })
        .buffered(MAX_CONCURRENT_READS)
        .collect()
        .await;
    Ok((reads.into_iter().collect::<Result<_>>()?, omitted))
}

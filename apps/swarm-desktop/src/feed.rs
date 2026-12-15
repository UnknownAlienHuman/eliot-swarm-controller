//! Background reads for chat and fleet projections: snapshot, coalesced
//! reread and live wake/drain. Cancellable client reads for Reactor's
//! one-shot background workers; no WinUI types, so they build everywhere.
//!
//! Snapshot recovery follows the issue's order: capture the committed cursor
//! first (`events.bounds`), then load the current reads, then read the
//! Agent's retained events up to that cursor. Live delivery continues
//! strictly after where that read stopped, so an event is either inside the
//! snapshot or delivered later, never both and never neither. Markdown is
//! parsed here, off the UI thread, into owned blocks keyed by content hash.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::Path;
use std::time::Duration;

use eliot_core::api::{GenerationBoundary, OwnerBulkDecideResponse, OwnerDecideRequest};
use eliot_core::{Event, Turn};

use crate::chat::{Conversation, Coverage, InputFailure, InputText, Invalidation, text_hash};
use crate::client;
use crate::markdown::{self, Doc};

/// `events.read` pages one snapshot reads at most. Each page holds at most
/// 1,000 of the Agent's own matching rows (the daemon reads them through its
/// agent index), so the work follows the Agent's history, not the journal;
/// a longer history continues through live delivery from where it stopped.
const SNAPSHOT_PAGES: usize = 64;

type Fallible<T> = eliot_core::Result<T>;

/// How many authoritative turns a snapshot reads; its journal events always
/// start at the Agent's creation (or the retention floor).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Depth {
    pub result_limit: usize,
}

impl Default for Depth {
    fn default() -> Self {
        Self {
            result_limit: crate::chat::TURN_PAGE,
        }
    }
}

impl Depth {
    /// "Load older": one more page of turns.
    pub fn older(self) -> Self {
        Self {
            result_limit: (self.result_limit + crate::chat::TURN_PAGE)
                .min(crate::chat::MAX_RESIDENT_TURNS),
        }
    }
}

/// One outstanding read per projection. Events during a read request one
/// more pass. A confirmed write also retires the older read's contents.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Refresh {
    #[default]
    Idle,
    Reading,
    Queued,
    Superseded,
}

impl Refresh {
    pub fn busy(self) -> bool {
        self != Self::Idle
    }

    pub fn begin(&mut self) -> bool {
        if self.busy() {
            if *self == Self::Reading {
                *self = Self::Queued;
            }
            return false;
        }
        *self = Self::Reading;
        true
    }

    pub fn supersede(&mut self) {
        if self.busy() {
            *self = Self::Superseded;
        }
    }

    pub fn finish(&mut self) -> bool {
        matches!(std::mem::take(self), Self::Queued | Self::Superseded)
    }
}

/// The daemon's exact admission receipt is the only source of pending
/// status. An inconclusive read retains any earlier admission.
pub enum DecisionReceipt {
    Applied(eliot_core::api::OwnerBulkDecisionApplied),
    Refused(String),
    Unknown(String),
    /// The ID is fenced. Its historical outcome is still unknown.
    Expired(String),
}

impl DecisionReceipt {
    pub fn pending(&self) -> bool {
        match self {
            Self::Applied(receipt) => receipt.pending,
            Self::Refused(_) | Self::Expired(_) => false,
            Self::Unknown(_) => true,
        }
    }

    fn refused(text: &str, uncertain: bool) -> Self {
        if uncertain {
            Self::Unknown(text.into())
        } else {
            Self::Refused(text.into())
        }
    }

    pub fn read(
        decision: &OwnerDecideRequest,
        reply: &Fallible<OwnerBulkDecideResponse>,
        followup: bool,
        previous: Option<Self>,
    ) -> Self {
        let result = match reply {
            Ok(reply) => reply,
            Err(error) => {
                // A transport or decoding failure cannot prove that the daemon
                // refused any individual item. Keep the original IDs for readback.
                return if error.code == eliot_core::ErrorCode::IdExpired {
                    Self::Expired(error.user_message())
                } else if !followup
                    && crate::live::classify(&error.code) == crate::live::ErrorClass::Refused
                {
                    Self::refused(&error.user_message(), false)
                } else {
                    previous.unwrap_or_else(|| {
                        Self::Unknown("Waiting for Swarm to confirm this decision.".into())
                    })
                };
            }
        };
        if let Some(outcome) = result
            .applied
            .iter()
            .find(|entry| entry.mutation_id == decision.id && entry.item == decision.item)
        {
            return Self::Applied(outcome.clone());
        }
        if let Some(outcome) = result
            .skipped
            .iter()
            .find(|entry| entry.mutation_id == decision.id && entry.item == decision.item)
        {
            return Self::refused(
                &format!(
                    "{}. Read the current item.",
                    eliot_core::reason_words(&outcome.reason),
                ),
                false,
            );
        }
        // An exact command can become unknown after admission. Only a missing
        // read leaves the previously confirmed state unchanged.
        let Some(failure) = result
            .failed
            .iter()
            .find(|entry| entry.mutation_id == decision.id && entry.item == decision.item)
        else {
            return previous.unwrap_or_else(|| Self::Unknown("No exact receipt returned.".into()));
        };
        match failure.code.as_str() {
            "id_expired" => Self::Expired(failure.message.clone()),
            _ => Self::refused(&failure.message, failure.uncertain),
        }
    }
}

/// One cursor drives all reads for the selected conversation. During startup
/// and recovery, accumulate changes until the snapshot is installed. A read
/// never overtakes another read, including one requested by a mutation.
pub struct Subscription {
    pending: Invalidation,
    refresh: Refresh,
}

impl Default for Subscription {
    fn default() -> Self {
        Self {
            pending: Invalidation::default(),
            refresh: Refresh::Reading,
        }
    }
}

impl Subscription {
    pub fn invalidate(&mut self, changes: Invalidation) {
        self.pending.merge(changes);
    }

    pub fn complete(&mut self) {
        self.refresh.finish();
    }

    pub fn take(&mut self) -> Option<Invalidation> {
        if !self.pending.any() || !self.refresh.begin() {
            return None;
        }
        Some(std::mem::take(&mut self.pending))
    }

    /// The transcript's coverage is the sole cursor. Reject a discontinuous
    /// page before any of its events or auxiliary reads can reach the view.
    pub fn receive(
        &mut self,
        convo: &mut Conversation,
        page: &Delivery,
        retry: bool,
    ) -> crate::live::Next {
        use crate::live::{Next, after_page};
        if page.after != convo.coverage().cursor {
            return Next::Resnapshot {
                reason: "conversation cursor changed".into(),
            };
        }
        let next = after_page(page.after, page.next, page.truncated, page.lagged);
        if !page.lagged {
            let mut changes = convo.apply_events(&page.events);
            if changes.generation_changed {
                return Next::Resnapshot {
                    reason: "a new run started".into(),
                };
            }
            convo.advance_cursor(page.next);
            // Use the ordinary quiet wake for failed optional reads and inputs
            // without a recorded outcome. No separate screen retry timer.
            changes.detail |=
                page.events.is_empty() && (retry || !convo.waiting_locals().is_empty());
            self.invalidate(changes);
        }
        next
    }

    pub fn detail_invalidated(&self) -> bool {
        self.pending.detail
    }
}

/// Hints from the resident transcript and the sidebar, never authority for
/// the outcome of a request. Snapshot reads also cover retained unknowns.
pub struct Hints {
    pub waiting: Vec<String>,
    pub check_inbox: bool,
    pub diagnosed: Option<i64>,
    pub panel: bool,
    pub cached: Option<(i64, crate::monitor::DetailParts)>,
}

#[derive(Clone, Debug)]
pub struct Projection {
    pub detail: crate::monitor::DetailUpdate,
    pub goal: Result<Option<eliot_core::api::GoalView>, String>,
    pub decisions: Result<Vec<eliot_core::api::OwnerInboxItem>, String>,
    pub holds: Vec<eliot_core::ProviderHold>,
    pub waiting: Vec<(String, Result<Option<InputFailure>, String>)>,
}

async fn projection(data_dir: &Path, agent: &str, hints: Hints) -> Fallible<Projection> {
    use eliot_core::AgentState;
    let detail = client::call(data_dir, &eliot_core::api::AgentGetRequest::new(agent)).await?;
    let current = &detail.agent;
    let goal = match client::call(
        data_dir,
        &eliot_core::api::GoalGetRequest {
            agent: agent.to_owned(),
            mode: eliot_core::api::GoalMode::Eliot,
        },
    )
    .await
    {
        Err(error) if error.code == eliot_core::ErrorCode::NotFound => Ok(None),
        reply => reply,
    }
    .map_err(|e| e.user_message());
    let decisions =
        if hints.check_inbox || !current.pending.is_empty() || current.state == AgentState::Unknown
        {
            let request = eliot_core::api::OwnerInboxRequest {
                after: None,
                limit: Some(eliot_core::api::OwnerInboxRequest::MAX_ROWS),
            };
            if let Err(error) = request.effective_limit() {
                Err(error.user_message())
            } else {
                eliot_client::client_call_typed(data_dir, "owner.inbox", &request)
                    .await
                    .map(|reply: eliot_core::api::OwnerInboxResponse| reply.items)
                    .map_err(|e| e.user_message())
            }
        } else {
            Ok(Vec::new())
        };
    let holds = if detail.provider_hold.is_some() {
        crate::config_client::provider_holds(data_dir)
            .await
            .map(|reply| reply.holds)
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let diagnose_loss = matches!(current.state, AgentState::Lost | AgentState::Failed)
        && !current.observe_only
        && hints.diagnosed != Some(current.generation);
    let ended = current.state.is_terminal();
    let mut waiting = Vec::new();
    if current.active_turn.is_none() && (ended || current.state == AgentState::Idle) {
        for command in hints.waiting.into_iter().take(4) {
            let read = client::input_failure(data_dir, agent, &command, ended)
                .await
                .map_err(|e| e.to_string());
            waiting.push((command, read));
        }
    }
    Ok(Projection {
        detail: crate::monitor::DetailUpdate::read(
            data_dir,
            detail,
            hints.panel,
            hints.cached,
            diagnose_loss,
        )
        .await,
        goal,
        decisions,
        holds,
        waiting,
    })
}

/// Everything one conversation snapshot read.
#[derive(Clone, Debug)]
pub struct Snapshot {
    pub coverage: Coverage,
    pub turns: Vec<Turn>,
    pub boundaries: Vec<GenerationBoundary>,
    pub events: Vec<Event>,
    pub inputs: Vec<(String, InputText)>,
    pub projection: Projection,
    pub docs: Vec<(u64, Doc)>,
}

/// A coalesced authoritative reread after events invalidated state.
#[derive(Clone, Debug)]
pub struct Reread {
    pub results: Option<client::TranscriptResults>,
    pub projection: Option<Projection>,
    pub inputs: Vec<(String, InputText)>,
    pub docs: Vec<(u64, Doc)>,
}

/// One live delivery: events strictly after the cursor and the next cursor.
#[derive(Clone, Debug)]
pub struct Delivery {
    /// The cursor this delivery read strictly after.
    pub after: i64,
    pub events: Vec<Event>,
    pub next: i64,
    pub truncated: bool,
    pub lagged: bool,
    pub docs: Vec<(u64, Doc)>,
}

fn parse_docs(texts: Vec<String>) -> Vec<(u64, Doc)> {
    let mut seen = HashSet::new();
    texts
        .into_iter()
        .filter_map(|text| {
            let hash = text_hash(&text);
            seen.insert(hash).then(|| (hash, markdown::parse(&text)))
        })
        .collect()
}

// The snapshot delivers generationless events for Agent invalidation. Only
// events bound to a generation and turn can contribute to input loading.
fn event_turn_key(event: &Event) -> Option<(i64, &str)> {
    Some((event.generation?, event.data.get("turn_id")?.as_str()?))
}

/// Commands of the turns the resident bounds will keep: the newest
/// [`crate::chat::MAX_RESIDENT_TURNS`] turn ids by first event (the order
/// the bounds evict by), so a snapshot fetches only resident input texts
/// instead of one RPC per `turn.started` in the whole scanned window, and
/// evicted prompts never load the budget (#642).
fn resident_commands(events: &[Event]) -> Vec<String> {
    let mut first = HashMap::new();
    for event in events {
        let Some(key) = event_turn_key(event) else {
            continue;
        };
        first.entry(key).or_insert((key.0, event.ts, event.seq));
    }
    let mut resident: Vec<_> = first.keys().copied().collect();
    resident.sort_by(|a, b| first[b].cmp(&first[a]));
    resident.truncate(crate::chat::MAX_RESIDENT_TURNS);
    let keep: HashSet<_> = resident.into_iter().collect();
    let mut commands: Vec<String> = events
        .iter()
        .filter(|event| event.kind == "turn.started")
        .filter_map(|event| {
            let key = event_turn_key(event)?;
            if keep.contains(&key) {
                return event.data.get("command_id")?.as_str().map(str::to_owned);
            }
            None
        })
        .collect();
    commands.sort();
    commands.dedup();
    commands
}

/// Snapshot one Agent: cursor first, then the reads, then its events.
pub async fn snapshot(
    data_dir: &Path,
    agent: &str,
    depth: Depth,
    hints: Hints,
    cancelled: &(dyn Fn() -> bool + Sync),
) -> Fallible<Snapshot> {
    let filter = client::chat_filter(agent);
    let bounds = client::call(
        data_dir,
        &eliot_core::api::EventsBoundsRequest {
            filter: filter.clone(),
        },
    )
    .await?;
    let projection = projection(data_dir, agent, hints).await?;
    let results = client::agent_results(data_dir, agent, depth.result_limit).await?;
    if projection.detail.agent.agent.generation != results.generation {
        return Err(eliot_core::Error::new(
            eliot_core::ErrorCode::Unknown,
            "Agent generation changed during snapshot",
        ));
    }
    // Every retained event of this Agent, from its creation: Agent ids
    // are never reused, so nothing of it lies below the retention floor
    // except what retention removed. Live delivery resumes at `next`.
    let scan = client::scan_events_budgeted(
        data_dir,
        bounds.pruned_through,
        bounds.hi,
        &filter,
        SNAPSHOT_PAGES,
        cancelled,
    )
    .await?;
    let events = scan.events;
    let deliveries = crate::chat::delivered_mail(&events, agent);
    let inputs =
        client::input_texts(data_dir, agent, resident_commands(&events), &deliveries).await;
    let docs = parse_docs(Conversation::markdown_texts(&results.turns, &events));
    Ok(Snapshot {
        coverage: Coverage {
            generation: results.generation,
            result_limit: depth.result_limit,
            has_older: results.has_older,
            cursor: scan.next,
            pruned_through: bounds.pruned_through,
            ..Coverage::default()
        },
        turns: results.turns,
        boundaries: results.boundaries,
        events,
        inputs,
        projection,
        docs,
    })
}

/// Authoritative reread of what a delivery invalidated, in one task.
pub async fn reread(
    data_dir: &Path,
    agent: &str,
    result_limit: usize,
    work: Invalidation,
    deliveries: Vec<String>,
    hints: Hints,
) -> Fallible<Reread> {
    let projection = if work.detail {
        Some(projection(data_dir, agent, hints).await?)
    } else {
        None
    };
    let results = if work.turns {
        Some(client::agent_results(data_dir, agent, result_limit).await?)
    } else {
        None
    };
    let inputs = client::input_texts(data_dir, agent, work.inputs, &deliveries).await;
    let docs = parse_docs(Conversation::markdown_texts(
        results
            .as_ref()
            .map_or(&[], |result| result.turns.as_slice()),
        &[],
    ));
    Ok(Reread {
        results,
        projection,
        inputs,
        docs,
    })
}

/// Run `future`, giving up promptly when the UI cancelled this task. A
/// dropped read only closes its IPC connection; it has no side effect.
#[expect(
    clippy::disallowed_methods,
    reason = "This helper owns the bounded cancellation poll."
)]
pub(crate) async fn cancellable<F: Future>(
    future: F,
    cancelled: &dyn Fn() -> bool,
) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    loop {
        tokio::select! {
            output = &mut future => return Some(output),
            () = tokio::time::sleep(Duration::from_millis(250)) => {
                if cancelled() {
                    return None;
                }
            }
        }
    }
}

/// One live step. `wake` long-polls for the first event and then drains the
/// burst; otherwise only drains. `Ok(None)` means the task was cancelled.
pub fn deliver(
    data_dir: &Path,
    agent: &str,
    after: i64,
    wake: bool,
    cancelled: &dyn Fn() -> bool,
) -> Fallible<Option<Delivery>> {
    client::block_on(async {
        let filter = client::chat_filter(agent);
        let Some(batch) = cancellable(
            client::event_batch(data_dir, after, &filter, wake),
            cancelled,
        )
        .await
        else {
            return Ok(None);
        };
        let batch = batch?;
        let docs = parse_docs(Conversation::markdown_texts(&[], &batch.events));
        Ok(Some(Delivery {
            after,
            events: batch.events,
            next: batch.next,
            truncated: batch.truncated,
            lagged: batch.lagged,
            docs,
        }))
    })
}

/// [`backoff`] inside a runtime that is already running (an `async`
/// block on a reader's worker): false when cancelled first.
#[expect(
    clippy::disallowed_methods,
    reason = "This helper owns the bounded wait of a running read."
)]
pub async fn pause(delay_ms: u64, cancelled: &dyn Fn() -> bool) -> bool {
    cancellable(
        tokio::time::sleep(Duration::from_millis(delay_ms)),
        cancelled,
    )
    .await
    .is_some()
}

/// Sleep for a reconnect backoff, giving up promptly on cancellation.
#[expect(
    clippy::disallowed_methods,
    reason = "This helper owns the bounded reconnect delay."
)]
pub fn backoff(delay_ms: u64, cancelled: &dyn Fn() -> bool) -> bool {
    client::block_on(async {
        cancellable(
            tokio::time::sleep(Duration::from_millis(delay_ms)),
            cancelled,
        )
        .await
        .is_some()
    })
}

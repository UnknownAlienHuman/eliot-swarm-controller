//! The conversation: a one-line Agent header with its "…" menu, the
//! retained history and live delivery, pending requests, and the one
//! composer (context chips, the field, model/access chips and Send, with
//! Interrupt while a turn runs).
//!
//! Enter sends and Shift+Enter keeps the line break: the window's key
//! handler ([`crate::shortcuts::take_plain_enter`]) tells the composer's
//! text change that came from Enter without Shift, and that change submits
//! instead.
//! While a turn runs, Send steers exactly that turn (the Codex composer's
//! behaviour); a steer refused because the turn just ended (or a harness
//! without steering) goes as the next message, said in one line. The
//! message shows in the conversation at once, with what it waits for, until
//! its turn starts.

mod composer;
mod decision;
mod drafts;
mod header;
mod live_feed;
mod transcript;

use super::move_ui;
use super::*;
use crate::state::ConversationTarget;
use eliot_core::api::CommandSubmitRequest;
use eliot_core::api::auth_login::{AuthLoginRequest, AuthLoginResponse};
use live_feed::{PreviewReply, PreviewState, PreviewTurn};
use transcript::starting_view;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct HoldTarget {
    conversation: ConversationTarget,
    kind: eliot_core::ProviderRestrictionKind,
    held_since: i64,
    updated_at: i64,
}

#[derive(Clone, Debug)]
pub(super) enum ChatMsg {
    ComposerChanged(String),
    AnswerChanged(u64, String, String, Vec<String>),
    AnswerUnchanged,
    SnapshotLoaded(u64, Option<eliot_core::Result<Box<Snapshot>>>),
    Delivered(u64, eliot_core::Result<Option<Box<Delivery>>>),
    BackoffDone(u64, bool),
    RereadLoaded(u64, Option<eliot_core::Result<Box<Reread>>>),
    LoadOlderRequested,
    /// The conversation is drawn (epoch); scroll its transcript to the
    /// end first when true.
    FollowLatest(u64, bool),
    /// The transcript's scroll to its end finished, or why not (epoch).
    ScrolledToEnd(u64, Result<(), String>),
    ToolsToggled(String, bool),
    CopyPart(String),
    CopyCode(String, usize),
    /// Copy a step's retained output (its part key).
    CopyOutput(String),
    /// Send, Steer or Resume with the draft, bound when it was clicked.
    DraftRequested(DraftAction),
    /// Retry the unresolved submission with its saved action, body, ledger
    /// key and mutation id, whatever the Agent state has become since.
    RetryPending(String),
    SendSubmitted(u64, Result<SendOutcome, SendFailure>),
    /// Interrupt the turn shown on the button (Agent, generation, turn).
    InterruptRequested(BoundAction),
    /// The composer ▾'s Stop turn while Steer shows: interrupt the running
    /// turn of the detail on screen.
    StopTurnChosen,
    /// A command's exact result or a failure to confirm its outcome.
    ControlWatched(u64, String, Box<MutationResult<CommandSubmitResponse>>),
    /// Approve or deny the request, with the offered choice when it has
    /// choices.
    ApprovalRequested(UiPending, bool, Option<String>),
    /// Decide an inbox item from the decision panel: its reference, the
    /// choice and its words.
    OwnerDecide(eliot_core::api::OwnerInboxItemRef, String, String),
    OwnerDecided(
        ConversationTarget,
        String,
        Box<MutationResult<eliot_core::api::OwnerDecideResponse>>,
    ),
    /// The reason typed for an unconfirmed outcome.
    DecideReason(String),
    /// Previous (-1) or next (1) item of the decision panel.
    DecisionStep(i32),
    /// Check again: read the open Agent and its inbox items anew.
    DecisionsRecheck,
    /// Wait out the hold: the strip hides until the hold changes.
    HoldWait,
    /// Clear the hold with the owner's evidence.
    HoldClear(eliot_core::api::ProviderCorrectiveEvidence),
    /// Sign in to the held harness (`auth.login`).
    SignIn,
    SignInFinished(u64, String, Fallible<String>),
    /// Read the conversation again after live updates stopped.
    LiveRetry,
    /// Add the draft as a note (`inject`).
    NoteRequested,
    /// A control that bound nothing, and why (shown in the alert).
    Refused(String),
    /// A note's admission: the Agent, the draft revision it cleared.
    NoteSubmitted(u64, String, u64, eliot_core::Result<String>),
    AnswerRequested(UiPending),
    HoldCleared(u64, eliot_core::Result<String>),
    /// A "…" menu entry, or Stop Agent.
    AgentMenu(menu_ui::Action),
    /// The Force stop banner's answer: true confirms the bound action.
    ForceStopAnswered(bool),
    /// Retry a local input that did not start (its part key).
    RetryInput(String),
    /// A `turn.preview.watch` reply (epoch, call, its turn), with the
    /// Markdown of its preview parsed off the UI thread; `None` once the
    /// call was cancelled.
    PreviewLoaded(u64, u64, PreviewTurn, Option<Box<PreviewReply>>),
}

fn can_answer(
    request: &UiPending,
    answers: &HashMap<String, eliot_core::requests::Answers>,
) -> bool {
    request
        .binding
        .request
        .as_ref()
        .and_then(|id| answers.get(id))
        .is_some_and(|answer| !answer.is_empty())
        && request.questions.iter().any(|question| {
            !question.is_secret && question.kind != eliot_core::requests::QuestionKind::Resource
        })
}

/// The Agent and generation a "…" entry acts on: the header shown when the
/// click is handled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct MenuBinding {
    agent: String,
    generation: i64,
}

/// Bound the exact command wait for controls and request answers.
const CONTROL_SETTLE_SECONDS: u64 = 10;

/// The outcome reason of an interrupt the daemon replaced with a proven stop.
const INTERRUPT_FELL_BACK: &str = "interrupt_unconfirmed_agent_stopped";

/// A retained failure's `code: reason: message` in [`command_reason`]'s
/// words: its message when it has one, else its last code in words.
fn failure_reason(reason: &str) -> String {
    let mut rest = reason.trim();
    while let Some((head, tail)) = rest.split_once(": ") {
        if head.contains(char::is_whitespace) {
            break;
        }
        rest = tail;
    }
    if rest.contains(char::is_whitespace) {
        rest.to_owned()
    } else {
        eliot_core::reason_words(rest)
    }
}

/// Why a command did not apply, in the daemon's words.
fn command_reason(outcome: Option<&serde_json::Value>) -> String {
    let field = |name: &str| {
        outcome
            .and_then(|outcome| outcome.get(name))
            .and_then(serde_json::Value::as_str)
            .filter(|text| !text.trim().is_empty())
    };
    field("message")
        .or_else(|| field("cause"))
        .map(str::to_owned)
        .or_else(|| {
            field("reason")
                .or_else(|| field("code"))
                .map(eliot_core::reason_words)
        })
        .unwrap_or_else(|| "No reason was reported.".to_owned())
}

/// Delay before the composer takes focus after an open or a send, and
/// before a send scrolls the transcript to its end: the next render has
/// realized the newest turn by then (ms).
const FOLLOW_DELAY_MS: u64 = 60;
/// The transcript viewer's automation id.
const TRANSCRIPT_ID: &str = "ConversationTranscript";

/// Bound on retained unresolved-submission snapshots (one per Agent): beyond
/// this, another Agent's entry is evicted to make room for the live one.
const MAX_PENDING_RETRIES: usize = 16;

/// The unresolved submission to retry for this Agent, if any: the saved
/// action, body, ledger key and mutation id verbatim. It deliberately takes
/// no fresh action: whatever Send would select from the current Agent state
/// (Steer while a turn runs, Resume while stopped) must not replace the
/// saved identity, or an already-admitted effect would run twice.
pub(super) fn retry_submission(
    pending: &HashMap<String, PendingRetry>,
    agent: &str,
) -> Option<PendingRetry> {
    pending.get(agent).cloned()
}

/// Release an abandoned snapshot and its ledger key. Same-ID recovery is
/// already impossible (any new submission mints fresh identity), so holding
/// the key only leaks it.
pub(super) fn abandon_retry(
    pending: &mut HashMap<String, PendingRetry>,
    ledger: &mut crate::state::MutationLedger,
    agent: &str,
) {
    if let Some(snapshot) = pending.remove(agent) {
        ledger.complete(&snapshot.ledger_key);
    }
}

/// Store a retained unresolved submission, pruning what can never be
/// retried and capping the map. Snapshots whose draft revision moved on are
/// dead (their revision cannot recur): drop them and release their keys.
/// When still over the cap, evict another Agent's entry in deterministic
/// order to make room for this live one. Replacing this Agent's own entry
/// releases a superseded key.
pub(super) fn retain_retry(
    pending: &mut HashMap<String, PendingRetry>,
    ledger: &mut crate::state::MutationLedger,
    drafts: &Drafts,
    agent: &str,
    snapshot: PendingRetry,
) {
    let dead: Vec<String> = pending
        .iter()
        .filter(|(id, kept)| drafts.revision(id) != kept.revision)
        .map(|(id, _)| id.clone())
        .collect();
    for id in dead {
        abandon_retry(pending, ledger, &id);
    }
    while pending.len() >= MAX_PENDING_RETRIES {
        let Some(victim) = pending
            .keys()
            .filter(|id| id.as_str() != agent)
            .min()
            .cloned()
        else {
            break;
        };
        abandon_retry(pending, ledger, &victim);
    }
    if let Some(old) = pending.insert(agent.to_owned(), snapshot)
        && old.ledger_key != pending[agent].ledger_key
    {
        ledger.complete(&old.ledger_key);
    }
}

/// The composer's text change that Enter (no Shift) made: the text before
/// it when the change only inserted one line break; `None` otherwise.
pub(super) fn enter_send_text(previous: &str, text: &str) -> Option<String> {
    let prefix = previous
        .chars()
        .zip(text.chars())
        .take_while(|(a, b)| a == b)
        .map(|(a, _)| a.len_utf8())
        .sum::<usize>();
    let suffix = previous[prefix..]
        .chars()
        .rev()
        .zip(text[prefix..].chars().rev())
        .take_while(|(a, b)| a == b)
        .map(|(a, _)| a.len_utf8())
        .sum::<usize>();
    let inserted = &text[prefix..text.len() - suffix];
    let removed = &previous[prefix..previous.len() - suffix];
    (removed.is_empty() && matches!(inserted, "\r" | "\n" | "\r\n")).then(|| previous.to_owned())
}

/// A draft submission that did not go through: the error, its code, and
/// what was submitted (to give the text back).
#[derive(Clone, Debug)]
pub(super) struct SendFailure {
    pub(super) error: eliot_core::Error,
    pub(super) mutation_id: String,
    pub(super) ledger_key: String,
    pub(super) text: String,
    pub(super) revision: u64,
    pub(super) action: DraftAction,
}

impl SendFailure {
    fn new(
        error: &eliot_core::Error,
        mutation_id: &str,
        ledger_key: &str,
        text: &str,
        revision: u64,
        action: &DraftAction,
    ) -> Self {
        Self {
            error: error.clone(),
            mutation_id: mutation_id.to_owned(),
            ledger_key: ledger_key.to_owned(),
            text: text.to_owned(),
            revision,
            action: action.clone(),
        }
    }
}

fn settles<T>(outcome: &Result<T, SendFailure>) -> bool {
    outcome
        .as_ref()
        .err()
        .is_none_or(|failure| !crate::state::uncertain(&failure.error))
}

/// What the composer's draft is submitted as, with the binding captured at
/// click time: the Agent, and for Steer its generation and active turn, for
/// Resume its retained generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum DraftAction {
    Send { agent: String },
    Steer(BoundAction),
    Resume { agent: String, generation: i64 },
}

impl DraftAction {
    fn agent(&self) -> &str {
        match self {
            Self::Send { agent } | Self::Resume { agent, .. } => agent,
            Self::Steer(bound) => &bound.agent,
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Send { .. } => "Send",
            Self::Steer(_) => "Steer",
            Self::Resume { .. } => "Resume",
        }
    }

    /// One ledger key per distinct action and draft revision.
    fn key(&self, revision: u64) -> String {
        match self {
            Self::Send { agent } => format!("send:{agent}:{revision}"),
            Self::Steer(bound) => format!(
                "steer:{}:{}:{}:{revision}",
                bound.agent,
                bound.generation,
                bound.turn.as_deref().unwrap_or_default()
            ),
            Self::Resume { agent, generation } => {
                format!("resume:{agent}:{generation}:{revision}")
            }
        }
    }
}

/// An unconfirmed submission kept with the draft: the exact action, body,
/// mutation id and ledger key to retry. The next identical Send reuses this
/// snapshot instead of rederiving identity, which could admit a second
/// effect.
#[derive(Clone, Debug)]
pub(super) struct PendingRetry {
    pub(super) action: DraftAction,
    pub(super) text: String,
    pub(super) revision: u64,
    pub(super) mutation_id: String,
    pub(super) ledger_key: String,
}

/// Reuse the unresolved snapshot for this Agent when the draft revision
/// still matches, whatever action is requested now. Retrying the saved
/// action, body, ledger key and mutation id can only repeat the same
/// effect; minting a fresh id for a reselected action (Resume after an
/// unconfirmed Send) could admit a second effect. A moved-on revision or
/// no snapshot means a genuinely new action with fresh identity (current
/// generation/turn conflict handling is unchanged).
pub(super) fn draft_retry(pending: Option<&PendingRetry>, revision: u64) -> Option<PendingRetry> {
    pending
        .filter(|snapshot| snapshot.revision == revision)
        .cloned()
}

/// The selected Agent's conversation, its delivery chain and per-Agent drafts.
pub(super) struct ChatState {
    // Conversation of the selected Agent.
    pub(super) convo: Option<Conversation>,
    pub(super) detail: Option<UiDetail>,
    pub(super) epoch: u64,
    pub(super) depth: Depth,
    pub(super) live: LiveStatus,
    pub(super) live_task: Option<ComponentTask>,
    /// Failed reads in a row of the open conversation (snapshot, feed and
    /// rereads): each waits longer, a success starts over.
    pub(super) pace: live::Pace,
    pub(super) read_task: Option<ComponentTask>,
    pub(super) subscription: feed::Subscription,
    pub(super) docs: HashMap<u64, Doc>,
    pub(super) render_cache: RenderCache,
    pub(super) items: Rc<Vec<Rc<RenderedItem>>>,
    pub(super) expanded: HashSet<String>,
    /// The composer, focused again after input is admitted, a launch and New.
    pub(super) composer_ref: ElementRef<TextBox>,
    /// The transcript's ScrollView, scrolled to its end after a send.
    pub(super) transcript_ref: ElementRef<ScrollView>,
    pub(super) pending_local: Option<(String, String, String)>,
    /// What the new Agent's first message waits for ("Starting Codex…"),
    /// carried from the launch to its conversation.
    pub(super) waiting_label: Option<String>,
    /// Launches from this window: the Agent, its first input and what was
    /// submitted, so Retry of a start that did not happen starts it again.
    pub(super) launches: HashMap<String, (String, Submitted)>,
    /// The open conversation came from a search suggestion: the keyboard
    /// stays in the search box (its arrows, Enter and Esc), so the latest
    /// turn is not followed by moving focus.
    pub(super) opened_from_search: bool,
    // Mutations.
    /// The composer's text, shared with the composer component.
    pub(super) drafts: Rc<std::cell::RefCell<Drafts>>,
    /// Unconfirmed submission identity per Agent, retried verbatim by
    /// Retry (or the next identical Send) instead of rederiving a fresh
    /// mutation id. Bounded, and abandoned on draft edits and Agent removal.
    pub(super) pending_retry: HashMap<String, PendingRetry>,
    /// The steers this window submitted, kept until settled.
    pub(super) steers_sent: crate::chat::SentSteers,
    pub(super) answers: HashMap<String, eliot_core::requests::Answers>,
    /// The Force stop awaiting confirmation, bound at its menu click, with
    /// the title shown in the question.
    pub(super) confirm_force: Option<(BoundAction, String)>,
    /// Refused Stop commands already told to the owner in this window.
    pub(super) control_failures: HashSet<String>,
    /// The Agent and generation whose Stop was sent and has not settled.
    pub(super) stopping: Option<(String, i64)>,
    /// The last generation of each Agent whose Stop applied (its row can
    /// lag behind until the next read).
    pub(super) stopped: HashMap<String, i64>,
    /// The open lost Agent's loss in words, read once per generation from
    /// `diagnose` (`None` inside: nothing to say beyond Lost).
    pub(super) loss: Option<(String, i64, Option<String>)>,
    /// The Eliot Goal last read for this conversation, `None` inside when absent.
    pub(super) goal: Option<(ConversationTarget, Option<eliot_core::api::GoalView>)>,
    /// The open Agent's last `goal.get` failed: the Agent and the error.
    /// `goal` keeps the value last read (an error is not "no goal").
    pub(super) goal_error: Option<(ConversationTarget, String)>,
    /// The open Agent's `owner.inbox` items (requests, unconfirmed
    /// outcomes), for the decision panel.
    pub(super) decisions: Option<(
        ConversationTarget,
        Vec<eliot_core::api::OwnerInboxItem>,
        i64,
    )>,
    /// The last `owner.inbox` read for the panel failed: what it shows is
    /// as of `decisions`' time, and it says so.
    pub(super) decisions_error: Option<String>,
    pub(super) hold_scope: Option<(HoldTarget, String)>,
    /// Sign-in feedback belongs to its conversation, not a command submit.
    pub(super) sign_in_status: Option<(u64, String)>,
    /// The hold the owner chose to wait out (Agent, hold start).
    pub(super) hold_waited: Option<(String, i64)>,
    /// The decision panel's shown item.
    pub(super) decision_at: usize,
    /// The reason typed for an unconfirmed outcome.
    pub(super) decide_reason: String,
    /// The open running turn's live draft and its one watch.
    pub(super) preview: PreviewState,
}

impl DesktopApp {
    /// Replace one Agent's draft (bumping its revision) and abandon its
    /// unresolved snapshot, if any: that revision can never recur, so the
    /// saved identity is unretryable and its ledger key must be released.
    /// Every draft edit goes through here so no stale snapshot survives it.
    fn store_draft_text(&mut self, agent: &str, text: String) {
        self.chat.drafts.borrow_mut().set(Some(agent), text);
        abandon_retry(&mut self.chat.pending_retry, &mut self.ledger, agent);
    }

    /// Submit the unresolved snapshot verbatim: its saved action, body,
    /// ledger key and mutation id, whatever the Agent state has become
    /// since. A fresh Send could now select Steer or Resume and admit a
    /// second effect under a fresh id; this path never reselects.
    fn retry_pending(&mut self, agent: &str, context: &ComponentContext<Self>) {
        if self.submitting() {
            return;
        }
        if self.data_dir.is_err() {
            return;
        }
        let Some(snapshot) = retry_submission(&self.chat.pending_retry, agent) else {
            self.set_status("Nothing to retry.");
            return;
        };
        self.in_flight_key = Some(snapshot.ledger_key.clone());
        self.alert = None;
        self.set_status(format!("Retry ({}).", snapshot.mutation_id));
        // The saved revision, so the composer empties and a later Send of
        // new text mints fresh identity.
        let agent_id = agent.to_owned();
        self.chat
            .drafts
            .borrow_mut()
            .ack(&agent_id, snapshot.revision);
        if !snapshot.text.trim().is_empty()
            && let Some(convo) = self.chat.convo.as_mut()
            && convo.agent() == agent_id
        {
            convo.note_local_input(&snapshot.mutation_id, &snapshot.text);
            convo.set_local_note(
                &snapshot.mutation_id,
                Some(
                    if matches!(snapshot.action, DraftAction::Steer(_)) {
                        "Steering the running turn…"
                    } else {
                        "Sending…"
                    }
                    .to_owned(),
                ),
            );
        }
        self.rebuild_items();
        self.follow_latest(true, context);
        let blank = snapshot.text.trim().is_empty();
        self.spawn_draft(
            snapshot.action,
            snapshot.mutation_id,
            snapshot.ledger_key,
            snapshot.text,
            snapshot.revision,
            blank,
            context,
        );
    }

    pub(super) fn chat_update(&mut self, msg: ChatMsg, context: &ComponentContext<Self>) {
        match msg {
            ChatMsg::ComposerChanged(text) => {
                let previous = self.composer_text();
                // The echo of a text the window set (a clear after Send, a
                // restore) is no edit: the draft revision stays.
                if text == previous {
                    return;
                }
                // Enter without Shift typed this line break: send instead.
                // A pending retry needs no text (promptless Resume), so it
                // satisfies the Enter guard on its own.
                if crate::shortcuts::take_plain_enter()
                    && let Some(sent) = enter_send_text(&previous, &text)
                {
                    let retry_ready = self
                        .selected_agent_id()
                        .is_some_and(|agent| self.chat.pending_retry.contains_key(&agent));
                    if (!sent.trim().is_empty() || retry_ready)
                        && let Some(primary) = self.primary_action()
                    {
                        self.update(primary, context);
                    }
                    return;
                }
                // Keep the text exactly as the TextBox reports it: a normalized
                // copy would differ, be written back, and move the caret (or end
                // an IME composition). Line endings are normalized at submission.
                if let Some(agent) = self.selected_agent_id() {
                    self.store_draft_text(&agent, text);
                } else {
                    self.chat.drafts.borrow_mut().set(None, text);
                }
            }
            ChatMsg::AnswerUnchanged => {}
            ChatMsg::AnswerChanged(epoch, request, question, values) => {
                if epoch != self.chat.epoch {
                    return;
                }
                let answers = self.chat.answers.entry(request).or_default();
                if values.is_empty() {
                    answers.remove(&question);
                } else if values != [""] || answers.contains_key(&question) {
                    answers.insert(question, eliot_core::requests::Answer { answers: values });
                }
            }
            ChatMsg::SnapshotLoaded(epoch, result) => {
                let Some(result) = result else { return };
                if epoch != self.chat.epoch {
                    return;
                }
                self.chat.read_task = None;
                match result {
                    Ok(snapshot) => {
                        let snapshot = *snapshot;
                        let first_load = self.chat.items.is_empty();
                        self.chat.pace.reset();
                        self.link_answered();
                        self.chat.docs.extend(snapshot.docs);
                        self.chat.subscription.complete();
                        let cursor = snapshot.coverage.cursor;
                        let mut generation_changed = false;
                        if let Some(convo) = self.chat.convo.as_mut() {
                            let missing =
                                convo.reset(snapshot.coverage, &snapshot.turns, &snapshot.events);
                            convo.apply_boundaries(&snapshot.boundaries);
                            generation_changed = missing.generation_changed;
                            convo.apply_inputs(snapshot.inputs);
                            convo.set_stale(None);
                            self.chat.subscription.invalidate(Invalidation {
                                inputs: missing
                                    .inputs
                                    .into_iter()
                                    .filter(|command| convo.missing_inputs().contains(command))
                                    .collect(),
                                ..Invalidation::default()
                            });
                        }
                        if generation_changed {
                            self.follow_next(
                                Next::Resnapshot {
                                    reason: "a new run started".to_owned(),
                                },
                                context,
                            );
                            return;
                        }
                        self.apply_projection(snapshot.projection, context);
                        self.rebuild_items();
                        self.report_refused_steers();
                        if first_load {
                            // The transcript opens at its newest turn: its
                            // far-edge anchor keeps the end only once the
                            // view is there, and a short history arrives in
                            // one frame at the top, so it is scrolled there
                            // once (observed live); typing goes to the
                            // composer.
                            self.follow_latest(true, context);
                        }
                        self.set_status("Retained history loaded; following live events.");
                        self.follow_next(Next::Wake { after: cursor }, context);
                        self.queue_reread(Invalidation::default(), context);
                    }
                    Err(error) => {
                        let next = live::after_error(&error);
                        self.set_status(format!("History read failed: {}", error.user_message()));
                        match next {
                            // A snapshot that cannot read its own window retries later.
                            Next::Resnapshot { reason } => {
                                self.follow_next(Next::Backoff { reason }, context)
                            }
                            other => self.follow_next(other, context),
                        }
                    }
                }
            }
            ChatMsg::Delivered(epoch, result) => {
                if epoch != self.chat.epoch {
                    return;
                }
                match result {
                    Ok(None) => {}
                    Ok(Some(delivery)) => {
                        let delivery = *delivery;
                        self.chat.pace.reset();
                        self.link_answered();
                        let retry = self.chat.decisions_error.is_some()
                            || self.chat.goal_error.is_some()
                            || (self.chat_details_shown() && !crate::window_place::hidden());
                        let Some(convo) = self.chat.convo.as_mut() else {
                            return;
                        };
                        let next = self.chat.subscription.receive(convo, &delivery, retry);
                        if !matches!(next, Next::Resnapshot { .. }) {
                            if !delivery.events.is_empty() {
                                self.chat.docs.extend(delivery.docs);
                                self.rebuild_items();
                                self.report_refused_steers();
                            }
                            self.queue_reread(Invalidation::default(), context);
                        }
                        self.follow_next(next, context);
                    }
                    Err(error) => {
                        let next = live::after_error(&error);
                        self.follow_next(next, context);
                    }
                }
            }
            ChatMsg::BackoffDone(epoch, proceed) => {
                if epoch == self.chat.epoch && proceed {
                    // Reconnect: capture a new cursor and reload the reads.
                    self.start_snapshot(context);
                }
            }
            ChatMsg::RereadLoaded(epoch, result) => {
                if epoch != self.chat.epoch {
                    return;
                }
                self.chat.read_task = None;
                let Some(result) = result else { return };
                let read = match result {
                    Ok(read) => *read,
                    Err(error) => {
                        self.follow_next(live::after_error(&error), context);
                        return;
                    }
                };
                let Some(convo) = self.chat.convo.as_mut() else {
                    return;
                };
                let generation = convo.coverage().generation;
                if read
                    .results
                    .as_ref()
                    .is_some_and(|r| r.generation != generation)
                    || read
                        .projection
                        .as_ref()
                        .is_some_and(|p| p.detail.agent.agent.generation != generation)
                {
                    self.follow_next(
                        Next::Resnapshot {
                            reason: "Agent generation changed".into(),
                        },
                        context,
                    );
                    return;
                }
                if let Some(results) = read.results {
                    convo.update_turn_coverage(results.generation, results.has_older);
                    convo.apply_turns(&results.turns);
                    convo.apply_boundaries(&results.boundaries);
                }
                convo.apply_inputs(read.inputs);
                self.chat.subscription.complete();
                self.chat.docs.extend(read.docs);
                if let Some(projection) = read.projection {
                    self.apply_projection(projection, context);
                }
                self.link_answered();
                self.rebuild_items();
                self.queue_reread(Invalidation::default(), context);
            }
            ChatMsg::LoadOlderRequested => {
                // The pressed button leaves the tree once every page is in;
                // focus WinUI moved from it would land on the oldest turn and
                // bring it into view instead of the text being read.
                self.take_focus(FocusTarget::Composer);
                self.chat.depth = self.chat.depth.older();
                self.set_status("Loading older retained history…");
                self.start_snapshot(context);
            }
            ChatMsg::FollowLatest(epoch, scroll) => {
                if epoch != self.chat.epoch {
                    return;
                }
                if scroll {
                    // WinUI clamps the offset to the end of the content.
                    let done = context.callback(move |outcome| {
                        Message::Chat(ChatMsg::ScrolledToEnd(epoch, outcome))
                    });
                    let requested = self.chat.transcript_ref.request_scroll_to(
                        0.0,
                        f64::MAX,
                        false,
                        move |outcome: Result<ScrollViewMetrics, IntegrationError>| {
                            done.call(outcome.map(|_| ()).map_err(|error| format!("{error:?}")));
                        },
                    );
                    if !requested {
                        self.set_status(
                            "The latest turn was not scrolled into view: the transcript was not realized",
                        );
                    }
                }
                // Typing goes on in the composer; focus would leave the
                // search box and close its list.
                if !self.chat.opened_from_search {
                    self.take_focus(FocusTarget::Composer);
                }
            }
            ChatMsg::ScrolledToEnd(epoch, outcome) => {
                if let (true, Err(error)) = (epoch == self.chat.epoch, outcome) {
                    self.set_status(format!(
                        "The latest turn was not scrolled into view: {error}"
                    ));
                }
            }
            ChatMsg::ToolsToggled(key, expanded) => {
                if expanded {
                    // A step opened while its turn runs stays in view when
                    // the turn ends: its finished log opens too.
                    if let Some(log) = crate::chat::log_part_key(&key)
                        .filter(|log| *log != key && key.contains("/tools:"))
                    {
                        self.chat.expanded.insert(views::log_key("open", &log));
                    }
                    self.chat.expanded.insert(key);
                } else {
                    self.chat.expanded.remove(&key);
                }
            }
            ChatMsg::RetryInput(key) => {
                let command = key.strip_prefix("fail:").unwrap_or(&key).to_owned();
                self.retry_input(&command, context);
            }
            ChatMsg::PreviewLoaded(epoch, call, turn, reply) => {
                self.preview_loaded(epoch, call, turn, reply);
            }
            ChatMsg::CopyPart(key) => {
                let text = self.shown_part_text(&key);
                match text.map(|text| (text.chars().count(), crate::clipboard::set_text(&text))) {
                    Some((count, Ok(()))) => self.set_status(format!("Copied {count} characters.")),
                    Some((_, Err(error))) => self.alert(format!("Copy failed: {error}")),
                    None => self.alert("That message is no longer loaded."),
                }
            }
            ChatMsg::CopyOutput(key) => {
                let output = self
                    .chat
                    .convo
                    .as_ref()
                    .and_then(|convo| convo.part(&key))
                    .and_then(|part| part.step)
                    .and_then(|step| step.output);
                match output.map(|(text, _)| crate::clipboard::set_text(&text)) {
                    Some(Ok(())) => self.set_status("Copied the output."),
                    Some(Err(error)) => self.alert(format!("Copy failed: {error}")),
                    None => self.alert("That output is no longer loaded."),
                }
            }
            ChatMsg::CopyCode(key, index) => {
                let code = self
                    .shown_part_text(&key)
                    .map(|text| crate::markdown::parse(&text))
                    .and_then(|doc| doc.code_blocks().get(index).map(|code| (*code).to_owned()));
                match code.map(|code| crate::clipboard::set_text(&code)) {
                    Some(Ok(())) => self.set_status("Copied code block."),
                    Some(Err(error)) => self.alert(format!("Copy failed: {error}")),
                    None => self.alert("That code block is no longer loaded."),
                }
            }
            ChatMsg::DraftRequested(action) => {
                if self.submitting() {
                    return;
                }
                if self.data_dir.is_err() {
                    return;
                }
                let agent_id = action.agent().to_owned();
                let text =
                    profiles::normalize_newlines(self.chat.drafts.borrow().text(Some(&agent_id)));
                // Attached files ride the message as its closing block.
                let text = crate::attachments::compose(&text, self.attached_to(&agent_id));
                // A plain Resume needs no text; Send and Steer do.
                let blank = text.trim().is_empty();
                if blank && !matches!(action, DraftAction::Resume { .. }) {
                    self.alert(format!(
                        "Type a message before {}.",
                        if matches!(action, DraftAction::Steer(_)) {
                            "steering"
                        } else {
                            "sending"
                        }
                    ));
                    return;
                }
                let revision = self.chat.drafts.borrow().revision(&agent_id);
                // An unconfirmed submission at this revision is retried
                // with its saved action, body, ledger key and mutation id,
                // whatever is requested now: a reselected action (Resume
                // from the sidebar or Monitor after an unconfirmed Send)
                // under a fresh id could admit a second effect. Anything
                // else is a genuinely new action: drop only a dead snapshot
                // (its revision can never recur, releasing its key) and
                // mint fresh identity. Edits already abandon theirs, so
                // this only catches a revision that moved on another way.
                if self
                    .chat
                    .pending_retry
                    .get(&agent_id)
                    .is_some_and(|pending| pending.revision != revision)
                {
                    abandon_retry(&mut self.chat.pending_retry, &mut self.ledger, &agent_id);
                }
                let retry = draft_retry(self.chat.pending_retry.get(&agent_id), revision);
                let (action, text, key, mutation_id) = match retry {
                    Some(snapshot) => {
                        // The ledger still holds this key (an uncertain
                        // outcome never releases it), so the snapshot id is
                        // the key's id: no new mutation id is minted. The
                        // saved action and body win over the request: the
                        // same effect retried can only repeat itself.
                        (
                            snapshot.action,
                            snapshot.text,
                            snapshot.ledger_key,
                            snapshot.mutation_id,
                        )
                    }
                    None => {
                        let key = action.key(revision);
                        let mutation_id = self.ledger.id_for(&key);
                        (action, text, key, mutation_id)
                    }
                };
                let blank = text.trim().is_empty();
                self.in_flight_key = Some(key.clone());
                let what = action.label();
                self.alert = None;
                self.set_status(format!("{what} ({mutation_id})…"));
                // At once: the composer empties (same revision, so a retry
                // keeps this id) and the message shows with what it waits for.
                self.chat.drafts.borrow_mut().ack(&agent_id, revision);
                self.clear_attached(&agent_id);
                if !blank
                    && let Some(convo) = self.chat.convo.as_mut()
                    && convo.agent() == agent_id
                {
                    convo.note_local_input(&mutation_id, &text);
                    convo.set_local_note(
                        &mutation_id,
                        Some(
                            if matches!(action, DraftAction::Steer(_)) {
                                "Steering the running turn…"
                            } else {
                                "Sending…"
                            }
                            .to_owned(),
                        ),
                    );
                }
                self.rebuild_items();
                self.follow_latest(true, context);
                self.spawn_draft(action, mutation_id, key, text, revision, blank, context);
            }
            ChatMsg::RetryPending(agent) => {
                self.retry_pending(&agent, context);
            }
            ChatMsg::SendSubmitted(epoch, outcome) => {
                self.send_submitted(epoch, outcome);
                if epoch == self.chat.epoch {
                    self.refresh_chat(context);
                }
            }
            ChatMsg::InterruptRequested(bound) => {
                let turn = bound.turn.clone().unwrap_or_default();
                let key = format!("interrupt:{}:{}:{turn}", bound.agent, bound.generation);
                self.submit_watched(context, "Stop", key, move |data_dir, mutation_id| {
                    let mut request = CommandSubmitRequest::submit(
                        mutation_id,
                        Some(bound.agent.clone()),
                        "interrupt",
                        serde_json::json!({}),
                    );
                    request.expected_generation = Some(bound.generation);
                    request.expected_turn_id = Some(turn);
                    client::block_on(client::call(data_dir, &request))
                });
            }
            ChatMsg::StopTurnChosen => {
                // Bound as the composer binds its own Stop turn: the open
                // Agent's running turn in the detail on screen.
                let detail = match self.bound_detail() {
                    Ok(detail) => detail,
                    // The Agent on screen is not read yet: say that, not
                    // that no turn runs.
                    Err(why) => {
                        self.alert(format!("Not stopped: {why}"));
                        return;
                    }
                };
                let bound = detail
                    .active_turn
                    .as_deref()
                    .filter(|_| !detail.observe_only)
                    .map(|turn| BoundAction::turn_control(&detail.agent, detail.generation, turn));
                match bound {
                    Some(bound) => self.chat_update(ChatMsg::InterruptRequested(bound), context),
                    None => self.alert("No turn is running now; nothing was stopped."),
                }
            }
            ChatMsg::OwnerDecide(item, choice, words) => {
                self.owner_decide(item, choice, words, context);
            }
            ChatMsg::OwnerDecided(target, words, result) => {
                self.owner_decided(target, &words, *result, context)
            }
            ChatMsg::DecideReason(text) => self.chat.decide_reason = text,
            ChatMsg::DecisionsRecheck => {
                // Check again reads the inbox whatever the facts.
                self.queue_reread(
                    Invalidation {
                        detail: true,
                        turns: true,
                        ..Invalidation::default()
                    },
                    context,
                );
            }
            ChatMsg::DecisionStep(step) => {
                self.chat.decision_at = self.chat.decision_at.saturating_add_signed(step as isize);
            }
            ChatMsg::HoldWait => {
                if let (Some(agent), Some(hold)) = (
                    self.selected_agent_id(),
                    self.chat
                        .detail
                        .as_ref()
                        .and_then(|detail| detail.provider_hold.as_ref()),
                ) {
                    self.chat.hold_waited = Some((agent, hold.held_since));
                }
            }
            ChatMsg::HoldClear(evidence) => self.clear_hold(evidence, context),
            ChatMsg::SignIn => {
                let (Ok(detail), Ok(data_dir)) = (self.bound_detail(), self.data_dir.clone())
                else {
                    return;
                };
                let harness = detail.harness.clone();
                let epoch = self.chat.epoch;
                self.chat.sign_in_status =
                    Some((epoch, format!("Requesting a {harness} sign-in…")));
                let _task = context.spawn_background(move |_| {
                    let result = client::block_on(eliot_client::client_call_typed(
                        &data_dir,
                        "auth.login",
                        &AuthLoginRequest {
                            harness: harness.clone(),
                            revision: None,
                        },
                    ))
                    .map(|reply: AuthLoginResponse| format!("{:?}", reply.status).to_lowercase())
                    .map_err(|error| error.user_message());
                    Message::Chat(ChatMsg::SignInFinished(epoch, harness, result))
                });
            }
            ChatMsg::SignInFinished(epoch, harness, result) => {
                if epoch != self.chat.epoch
                    || !self
                        .bound_detail()
                        .is_ok_and(|detail| detail.harness == harness)
                {
                    return;
                }
                let note = match result {
                    Ok(status) => format!("{harness} sign-in: {status}."),
                    Err(error) => format!("{harness} sign-in was not confirmed: {error}"),
                };
                self.chat.sign_in_status = Some((epoch, note));
                self.refresh_chat(context);
            }
            ChatMsg::LiveRetry => self.start_snapshot(context),
            ChatMsg::NoteRequested => self.add_note(context),
            ChatMsg::Refused(reason) => self.alert(reason),
            ChatMsg::NoteSubmitted(epoch, agent, revision, outcome) => {
                self.settle_mutation(
                    outcome
                        .as_ref()
                        .err()
                        .is_none_or(|error| !crate::state::uncertain(error)),
                );
                if outcome.is_ok() && self.chat.drafts.borrow_mut().ack(&agent, revision) {
                    self.clear_attached(&agent);
                }
                if epoch != self.chat.epoch {
                    return;
                }
                match outcome {
                    Ok(state) => {
                        self.set_status(format!("Note added: {state}."));
                    }
                    Err(error) if crate::state::uncertain(&error) => self.alert(format!(
                        "Add as a note: not confirmed (trying again reuses its id): {}",
                        error.user_message()
                    )),
                    Err(error) => {
                        self.alert(format!("Add as a note refused: {}", error.user_message()))
                    }
                }
                self.refresh_chat(context);
            }
            ChatMsg::ApprovalRequested(request, approve, choice) => {
                if !self.current_request(&request) {
                    return;
                }
                let verb = if approve { "Approve" } else { "Deny" };
                let key = format!(
                    "{verb}:{}:{}:{}:{}",
                    request.binding.agent,
                    request.binding.generation,
                    request.binding.request.clone().unwrap_or_default(),
                    choice.as_deref().unwrap_or_default()
                );
                self.submit_watched(context, verb, key, move |data_dir, mutation_id| {
                    let name = if approve { "approve" } else { "deny" };
                    let mut args = serde_json::Map::new();
                    if let Some(choice) = choice {
                        args.insert("choice_id".to_owned(), serde_json::Value::String(choice));
                    }
                    let mut command = CommandSubmitRequest::submit(
                        mutation_id,
                        Some(request.binding.agent.clone()),
                        name,
                        serde_json::Value::Object(args),
                    );
                    command.expected_generation = Some(request.binding.generation);
                    command.request_id = Some(request.binding.request.clone().unwrap_or_default());
                    client::block_on(client::call(data_dir, &command))
                });
            }
            ChatMsg::AnswerRequested(request) => {
                if !self.current_request(&request) || !can_answer(&request, &self.chat.answers) {
                    return;
                }
                let answer = self
                    .chat
                    .answers
                    .get(request.binding.request.as_deref().unwrap_or_default())
                    .cloned()
                    .unwrap_or_default();
                let answers = serde_json::to_value(&answer).expect("answer map encodes");
                let answer = answers.to_string();
                // The payload is part of the action: edited answers are a new
                // action with a new id, never a same-id retry with other data.
                let key = format!(
                    "answer:{}:{}:{}:{:x}",
                    request.binding.agent,
                    request.binding.generation,
                    request.binding.request.clone().unwrap_or_default(),
                    crate::chat::text_hash(&answer)
                );
                self.submit_watched(context, "Answer", key, move |data_dir, mutation_id| {
                    if !answers.is_object() {
                        return Err(eliot_core::Error::new(
                            eliot_core::ErrorCode::Invalid,
                            "answers must be a JSON object keyed by question id",
                        ));
                    }
                    let mut command = CommandSubmitRequest::submit(
                        mutation_id,
                        Some(request.binding.agent.clone()),
                        "answer",
                        serde_json::json!({ "answers": answers }),
                    );
                    command.expected_generation = Some(request.binding.generation);
                    command.request_id = Some(request.binding.request.clone().unwrap_or_default());
                    client::block_on(client::call(data_dir, &command))
                });
            }
            ChatMsg::HoldCleared(epoch, outcome) => {
                let what = "Clear hold";
                self.settle_mutation(
                    outcome
                        .as_ref()
                        .err()
                        .is_none_or(|error| !crate::state::uncertain(error)),
                );
                if epoch != self.chat.epoch {
                    return;
                }
                match outcome {
                    Ok(state) => self.set_status(format!("Hold {state}.")),
                    Err(error) if crate::state::uncertain(&error) => self.alert(format!(
                        "{what}: not confirmed (trying again reuses its id): {}",
                        error.user_message()
                    )),
                    Err(error) => self.alert(format!("{what} refused: {}", error.user_message())),
                }
                self.refresh_chat(context);
            }
            ChatMsg::ControlWatched(epoch, what, outcome) => {
                let state = match outcome.as_ref() {
                    Ok(reply) => reply.state,
                    Err(error) if crate::state::uncertain(error) => {
                        eliot_core::CommandState::Unknown
                    }
                    Err(_) => eliot_core::CommandState::Rejected,
                };
                self.finish_control(state);
                if epoch != self.chat.epoch {
                    return;
                }
                match *outcome {
                    Ok(reply) => self.report_control(
                        &what,
                        &reply.command_id,
                        reply.state,
                        reply.outcome.as_ref(),
                        context,
                    ),
                    Err(error) => {
                        if crate::state::uncertain(&error) {
                            self.alert(format!(
                                "{what}: not confirmed (trying again reuses its id): {}",
                                error.user_message()
                            ));
                        } else {
                            self.alert(format!("{what} refused: {}", error.user_message()));
                        }
                        self.refresh_chat(context);
                    }
                }
            }
            ChatMsg::AgentMenu(action) => {
                // Bound now, to the Agent and generation the header shows,
                // taken together from one readback of that Agent.
                match self.bound_detail() {
                    Ok(detail) => {
                        let binding = MenuBinding {
                            agent: detail.agent.clone(),
                            generation: detail.generation,
                        };
                        self.agent_menu(action, binding, context);
                    }
                    // The goal reads apart from the detail: the dialog
                    // opens and reads it, or says why it could not.
                    Err(reason) => match (action, self.selected_agent_id()) {
                        (menu_ui::Action::Goal, Some(agent)) => {
                            self.goal_update(goal_ui::GoalMsg::Open(agent), context);
                        }
                        _ => self.alert(reason),
                    },
                }
            }
            ChatMsg::ForceStopAnswered(confirmed) => {
                let Some((bound, _)) = self.chat.confirm_force.take() else {
                    return;
                };
                if !confirmed {
                    return;
                }
                let key = format!("stop:{}:{}:true", bound.agent, bound.generation);
                let target = (bound.agent.clone(), bound.generation);
                let sent = self.submit_watched(
                    context,
                    "Force stop",
                    key,
                    move |data_dir, mutation_id| {
                        let mut request = CommandSubmitRequest::submit(
                            mutation_id,
                            Some(bound.agent.clone()),
                            "stop",
                            serde_json::json!({ "force": true }),
                        );
                        request.expected_generation = Some(bound.generation);
                        client::block_on(client::call(data_dir, &request))
                    },
                );
                if sent {
                    self.chat.stopping = Some(target);
                }
            }
        }
    }

    /// Add the draft as a note to the open Agent (`inject` at `soonest`):
    /// into its context at the next safe point of a running turn, else with
    /// the next input, without starting a turn. The draft stays until the
    /// daemon admits the note.
    fn add_note(&mut self, context: &ComponentContext<Self>) {
        if self.submitting() {
            return;
        }
        // The Agent and generation together, from one readback of the open
        // Agent.
        let (agent, generation) = match self.bound_detail() {
            Ok(detail) => (detail.agent.clone(), detail.generation),
            Err(reason) => {
                self.alert(reason);
                return;
            }
        };
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let text = profiles::normalize_newlines(self.chat.drafts.borrow().text(Some(&agent)));
        let text = crate::attachments::compose(&text, self.attached_to(&agent));
        if text.trim().is_empty() {
            self.alert("Type a note first.");
            return;
        }
        let revision = self.chat.drafts.borrow().revision(&agent);
        let key = format!("note:{agent}:{generation}:{revision}");
        let mutation_id = self.ledger.id_for(&key);
        self.in_flight_key = Some(key);
        self.alert = None;
        self.set_status(format!("Add as a note ({mutation_id})…"));
        let epoch = self.chat.epoch;
        let _task = context.spawn_background(move |_| {
            let outcome = client::block_on(async {
                client::check_text(&text, eliot_core::limits::MAX_TEXT_BYTES)?;
                let args = serde_json::to_value(eliot_core::InjectArgs {
                    text: text.clone(),
                    point: eliot_core::InjectPoint::Soonest,
                    expires_at_ms: None,
                })
                .map_err(|_| {
                    eliot_core::Error::new(
                        eliot_core::ErrorCode::Invalid,
                        "the note could not be encoded",
                    )
                })?;
                let mut request =
                    CommandSubmitRequest::submit(mutation_id, Some(agent.clone()), "inject", args);
                request.expected_generation = Some(generation);
                client::call(&data_dir, &request).await
            })
            .map(|reply| submit_note(&reply));
            Message::Chat(ChatMsg::NoteSubmitted(epoch, agent, revision, outcome))
        });
    }

    fn current_request(&self, request: &UiPending) -> bool {
        self.bound_detail().is_ok_and(|detail| {
            detail
                .pending
                .iter()
                .any(|pending| pending.binding == request.binding)
        })
    }

    /// The open Agent's readback, when it is of that Agent: a control takes
    /// its Agent, generation and turn from it together. Otherwise why not,
    /// in words the window shows (a readback still in flight, or one of
    /// another Agent after a switch).
    pub(super) fn bound_detail(&self) -> Result<&UiDetail, String> {
        let agent = self
            .selected_agent_id()
            .ok_or_else(|| "No task is open.".to_owned())?;
        let detail = self
            .chat
            .detail
            .as_ref()
            .ok_or_else(|| "The task's details are still being read; try again.".to_owned())?;
        if detail.agent != agent {
            return Err(format!(
                "The details shown are of {}, not of the open task {agent}; nothing was sent. Try again once they are read.",
                detail.agent
            ));
        }
        Ok(detail)
    }

    /// Stop this Agent generation (its process and session), from the
    /// header, the Monitor or a menu; the outcome is reported when it settles.
    pub(super) fn stop_agent(
        &mut self,
        agent: &str,
        generation: i64,
        context: &ComponentContext<Self>,
    ) {
        let bound = BoundAction::agent_control(agent, generation);
        let key = format!("stop:{}:{}:false", bound.agent, bound.generation);
        let sent = self.submit_watched(context, "Stop Agent", key, move |data_dir, mutation_id| {
            let mut request = CommandSubmitRequest::submit(
                mutation_id,
                Some(bound.agent.clone()),
                "stop",
                serde_json::json!({ "force": false }),
            );
            request.expected_generation = Some(bound.generation);
            client::block_on(client::call(data_dir, &request))
        });
        if sent {
            self.chat.stopping = Some((agent.to_owned(), generation));
        }
    }

    /// How this Agent generation's Stop button shows; `None` once its Stop
    /// applied, before the next read says so.
    pub(super) fn stop_button(
        &self,
        agent: &str,
        generation: i64,
    ) -> Option<monitor_view::StopButton> {
        use monitor_view::StopButton;
        if self.chat.stopped.get(agent) == Some(&generation) {
            return None;
        }
        let stopping = self
            .chat
            .stopping
            .as_ref()
            .is_some_and(|(id, run)| id == agent && *run == generation);
        Some(if stopping {
            StopButton::Stopping
        } else if self.submitting() {
            StopButton::Waiting
        } else {
            StopButton::Ready
        })
    }

    /// A watched control reached its end, so the next action may start. An
    /// unknown result keeps its mutation id: trying again reads it back.
    fn finish_control(&mut self, state: eliot_core::CommandState) {
        use eliot_core::CommandState;
        self.settle_mutation(state.is_terminal());
        if let Some((agent, generation)) = self.chat.stopping.take()
            && state == CommandState::Applied
        {
            self.chat.stopped.insert(agent, generation);
        }
    }

    /// A control whose refusal the owner must see: a command can be admitted
    /// and refused by the harness afterwards, so its final state is watched
    /// ([`ChatMsg::ControlWatched`]).
    fn submit_watched(
        &mut self,
        context: &ComponentContext<Self>,
        what: &str,
        key: String,
        work: impl FnOnce(&Path, String) -> eliot_core::Result<CommandSubmitResponse> + Send + 'static,
    ) -> bool {
        if self.submitting() {
            self.alert("Waiting for the last action to settle.");
            return false;
        }
        let Ok(data_dir) = self.data_dir.clone() else {
            return false;
        };
        let mutation_id = self.ledger.id_for(&key);
        self.in_flight_key = Some(key);
        self.alert = None;
        self.set_status(format!("{what} ({mutation_id})…"));
        let what = what.to_owned();
        let epoch = self.chat.epoch;
        let _task = context.spawn_background(move |cancel| {
            let result = work(&data_dir, mutation_id).and_then(|mut reply| {
                if !reply.state.is_terminal() && reply.state != eliot_core::CommandState::Unknown {
                    let command = settle_command(
                        &data_dir,
                        &reply.command_id,
                        CONTROL_SETTLE_SECONDS,
                        &|| cancel.is_cancelled(),
                    )
                    .map_err(|reason| {
                        eliot_core::Error::new(eliot_core::ErrorCode::Unknown, reason)
                    })?;
                    reply.state = command.state;
                    reply.outcome = command.outcome;
                }
                Ok(reply)
            });
            Message::Chat(ChatMsg::ControlWatched(epoch, what, Box::new(result)))
        });
        true
    }

    /// A Stop the daemon retained as refused, told once while its Agent is
    /// still live (also after a restart of this window).
    fn show_control_failure(&mut self) {
        let Some(failure) = self.chat.detail.as_ref().and_then(|detail| {
            let ended = matches!(
                detail.state,
                eliot_core::AgentState::Stopped
                    | eliot_core::AgentState::Failed
                    | eliot_core::AgentState::Lost
            );
            detail.control_failure.clone().filter(|_| !ended)
        }) else {
            return;
        };
        if self.chat.control_failures.insert(failure.command_id) {
            let what = if failure.verb == "stop" {
                "Stop Agent"
            } else {
                "Stop"
            };
            self.alert(format!(
                "{what} refused: {}",
                failure_reason(&failure.reason)
            ));
        }
    }

    /// The final state of a watched control, in words.
    fn report_control(
        &mut self,
        what: &str,
        command: &str,
        state: eliot_core::CommandState,
        outcome: Option<&serde_json::Value>,
        context: &ComponentContext<Self>,
    ) {
        use eliot_core::CommandState;
        self.chat.control_failures.insert(command.to_owned());
        let fell_back = outcome
            .and_then(|outcome| outcome.get("reason"))
            .and_then(serde_json::Value::as_str)
            == Some(INTERRUPT_FELL_BACK);
        match state {
            _ if fell_back => {
                self.alert("The turn did not confirm that it stopped, so Swarm stopped the Agent.")
            }
            CommandState::Applied => self.set_status(format!("{what}: done.")),
            CommandState::Unknown => self.alert(format!(
                "{what}: the result is not confirmed. {}",
                command_reason(outcome)
            )),
            _ => self.alert(format!("{what} refused: {}", command_reason(outcome))),
        }
        self.refresh_chat(context);
        // The sidebar, Monitor and project page show the new state now, not
        // at their next poll.
        if !self.nav.agents_loading {
            self.refresh_head(context);
        }
        if self.main == Main::Project {
            self.read_project(context);
        }
    }

    /// The Home screen (§8.1): one centred column at the Home width, its
    /// parts apart by the Home gap: the question ("What should we build?",
    /// Title), a §8.2 state under it when there is one (no projects, a
    /// missing folder), a refusal notice when there is one, the composer
    /// (Project, Workspace, Model, Access, Start task: the project chip
    /// names the selected project), then at most three quick actions, none
    /// of which sends anything: Review the open PRs (fills the composer),
    /// Schedule an automation, and Continue · {the last task} when there is
    /// one. No hero, no metric cards.
    fn home_view(
        &self,
        alert: Option<View>,
        composer: View,
        context: &mut ViewContext<Self>,
    ) -> View {
        const REVIEW: &str =
            "Review the open pull requests in this repository and summarize what needs attention.";
        let narrow = self.narrow_main();
        let last = self
            .nav
            .agents
            .iter()
            .filter(|agent| !agent.native_child && !agent.archived)
            .max_by_key(|agent| agent.updated_at)
            .cloned();
        // The row rule: the icon, then the label on one line in the star
        // cell, ending in "…" when it is longer than the card (the card's
        // name and tooltip carry it whole), so every card has one height.
        let card = |glyph: &str, label: &str| {
            Border::new()
                .margin(Thickness::xy(
                    tokens::spacing::TEXT_INSET - tokens::spacing::INSET,
                    0.0,
                ))
                .content(controls::row_grid(
                    Some(controls::icon(glyph)),
                    controls::body(label.to_owned())
                        .text_trimming(TextTrimming::CharacterEllipsis)
                        .into(),
                    None,
                    tokens::spacing::ROW,
                ))
        };
        // Each card with its label, whole in its tooltip where it trims.
        let mut cards: Vec<(String, Button, String)> = vec![
            (
                "review".to_owned(),
                controls::suggestion()
                    .automation_name("Review the open PRs")
                    .on_click(
                        context.message(Message::Chat(ChatMsg::ComposerChanged(REVIEW.to_owned()))),
                    )
                    .content(card(controls::glyph::DIFF, "Review the open PRs")),
                "Review the open PRs".to_owned(),
            ),
            (
                "automation".to_owned(),
                controls::suggestion()
                    .automation_name("Schedule an automation")
                    .on_click(context.message(Message::Shell(ShellMsg::PlaceOpened(
                        page_ui::Place::Automations,
                    ))))
                    .content(card(controls::glyph::SCHEDULE, "Schedule an automation")),
                "Schedule an automation".to_owned(),
            ),
        ];
        if let Some(agent) = last {
            let label = format!("Continue \u{b7} {}", self.agent_label(&agent));
            cards.push((
                format!("continue:{}", agent.id),
                controls::suggestion()
                    .automation_name(label.clone())
                    .on_click(context.message(Message::Shell(ShellMsg::AgentOpened(agent))))
                    .content(card(controls::glyph::HISTORY, &label)),
                label,
            ));
        }
        let title: View = controls::page_title(if self.launch.chat {
            "What would you like to chat about?"
        } else {
            "What should we build?"
        })
        .horizontal_alignment(HorizontalAlignment::Center)
        .text_wrapping(TextWrapping::Wrap)
        .into();
        // A §8.2 state under the question, in its stated words; otherwise
        // nothing: the composer's project chip names the project.
        let place: Option<View> = if self.launch.chat {
            None
        } else if self.nav.projects.is_empty() && self.launch.workspace.is_empty() {
            Some(
                controls::body("Add a project or start a chat.")
                    .horizontal_alignment(HorizontalAlignment::Center)
                    .text_wrapping(TextWrapping::Wrap)
                    .into(),
            )
        } else if self.launch_folder_missing() {
            Some(
                controls::body(
                    "Project folder not found. Choose another project, or fix its registration in Settings \u{203a} Projects.",
                )
                .foreground(ThemeBrush::SystemCritical)
                .horizontal_alignment(HorizontalAlignment::Center)
                .text_wrapping(TextWrapping::Wrap)
                .into(),
            )
        } else {
            None
        };
        // The title names the project by its origin: the last known while
        // its Git metadata refreshes, and it says so.
        let refreshing = (!self.launch.chat && self.git_refreshing_at(&self.launch.workspace))
            .then(|| {
                controls::secondary(GIT_REFRESHING)
                    .horizontal_alignment(HorizontalAlignment::Center)
                    .into()
            });
        ScrollViewer::new()
            .grid_row(1)
            .vertical_scroll_bar_visibility(ScrollBarVisibility::Auto)
            .content(
                Border::new().content(
                    StackPanel::new()
                        .column(
                            tokens::layout::HOME_WIDTH,
                            tokens::layout::HOME_TOP,
                            tokens::spacing::XL,
                        )
                        .spacing(tokens::spacing::HOME_GROUP_GAP)
                        .keyed_children(crate::views::slots([
                            Some(
                                StackPanel::new()
                                    .spacing(tokens::spacing::SM)
                                    .keyed_children(crate::views::slots([
                                        Some(title),
                                        place,
                                        refreshing,
                                    ]))
                                    .into(),
                            ),
                            alert,
                            Some(composer),
                            Some(
                                // The cards share the column in equal cells
                                // of one height; a narrow main area stacks
                                // them, one full-width card per line, so no
                                // label is cut.
                                cards_grid(narrow, cards.len())
                                    .keyed_children(cards.into_iter().enumerate().map(
                                        |(index, (key, card, label))| {
                                            let (row, column) =
                                                if narrow { (index, 0) } else { (0, index) };
                                            KeyedView::new(
                                                key,
                                                card.grid_row(row as i32)
                                                    .grid_column(column as i32)
                                                    .horizontal_alignment(
                                                        HorizontalAlignment::Stretch,
                                                    )
                                                    .vertical_alignment(VerticalAlignment::Stretch)
                                                    .tooltip(label),
                                            )
                                        },
                                    ))
                                    .into(),
                            ),
                        ])),
                ),
            )
            .into()
    }

    /// The Settings page is drawn here too, over the transcript component,
    /// which stays mounted: Settings leaves the conversation, and the
    /// transcript removes its parts over later frames, as when another
    /// conversation opens (`views::Transcript`), instead of tearing them all
    /// down in one frame. Back to tasks builds it again from its end.
    pub(super) fn chat_view(&self, context: &mut ViewContext<Self>) -> View {
        // The running seconds tick only while a conversation is on screen.
        views::clock::set_shown(
            self.main == Main::Conversation && self.selected_agent_id().is_some(),
        );
        let transcript = self.transcript_view(context);
        if self.main != Main::Conversation {
            let content = match self.main {
                Main::Project => self.project_view(context),
                Main::Task => self.task_view(context),
                Main::Inbox => self.inbox_view(context),
                Main::Agents => self.monitor_view(context),
                Main::Automations => self.triggers_page(context),
                Main::Conversation | Main::Settings => self.settings_view(context),
            };
            // Opaque over the transcript beneath: the card's background on
            // the window's base, so it reads as the card itself; its corners
            // follow the main card's (a Border does not clip its child).
            let radius = tokens::layout::CARD_RADIUS;
            let corners = if self.panel_shown() && self.main == Main::Project {
                CornerRadius::new(radius, 0.0, 0.0, radius)
            } else {
                CornerRadius::uniform(radius)
            };
            let page = Border::new()
                .grid_row(1)
                .background(ThemeBrush::SolidBackground)
                .corner_radius(corners)
                .content(
                    Border::new()
                        .background(ThemeBrush::CardBackground)
                        .corner_radius(corners)
                        .content(content),
                );
            return Grid::new()
                .rows([
                    GridLength::Auto,
                    GridLength::STAR,
                    GridLength::Auto,
                    GridLength::Auto,
                    GridLength::Auto,
                    GridLength::Auto,
                ])
                // The transcript stays mounted under the page (by its key,
                // in every layout of this grid).
                .keyed_children([
                    KeyedView::new("transcript", transcript),
                    KeyedView::new("page", page),
                ])
                .into();
        }
        let agent = self.selected_agent_id();
        let header: Option<View> = agent
            .as_deref()
            .map(|agent| self.header_view(agent, context));
        // The transcript stays in place without an open Agent too, so the
        // conversation just left is removed over later frames, not at once
        // (`views::Transcript`); the start or Home screen covers it.
        let home = agent.is_none() && self.launch.starting.is_none();
        let cover: Option<View> = match agent {
            // The start is being submitted: the message and what happens
            // now, at once (no empty pause after Send).
            None if self.launch.starting.is_some() => {
                let (text, label) = self.launch.starting.clone().unwrap_or_default();
                Some(starting_view(&text, &label))
            }
            // Home is built below, around the notice and the composer.
            _ => None,
        };
        let reconnect = self.reconnect_notice();
        let alert: Option<View> = match (&self.chat.confirm_force, &self.alert) {
            (Some((bound, title)), _) => Some(self.force_stop_banner(bound, title, context)),
            // A restart in progress says so once, over the reads it stalls.
            (None, _) if reconnect.is_some() => reconnect,
            (None, Some(text)) => {
                let queue: Option<View> = if self
                    .launch
                    .queue_offer
                    .as_ref()
                    .is_some_and(|offer| &offer.alert == text)
                {
                    Some(
                        controls::text_button()
                            .grid_column(2)
                            .is_enabled(!self.submitting())
                            .automation_name("Queue it")
                            .on_click(context.message(Message::Launch(LaunchMsg::QueueRequested)))
                            .content("Queue it")
                            .into(),
                    )
                } else {
                    None
                };
                Some(
                    Border::new()
                        .grid_row(4)
                        .column(tokens::layout::READING_WIDTH, tokens::spacing::SM, 0.0)
                        // Alerts are refusals, uncertain outcomes and failed
                        // reads: the attention surface and mark, the text in
                        // the body color so it stays easy to read.
                        .background(ThemeBrush::SystemCriticalBackground)
                        .border_brush(ThemeBrush::SystemCritical)
                        .border_thickness(Thickness::uniform(tokens::layout::HAIRLINE))
                        .corner_radius(tokens::radius::CONTAINER)
                        .padding(Thickness::new(
                            tokens::spacing::MD,
                            tokens::spacing::XS,
                            tokens::spacing::XS,
                            tokens::spacing::XS,
                        ))
                        .content(
                            Grid::new()
                                .columns([
                                    GridLength::Auto,
                                    GridLength::STAR,
                                    GridLength::Auto,
                                    GridLength::Auto,
                                ])
                                .column_spacing(tokens::spacing::SM)
                                .keyed_children(crate::views::slots([
                                    Some(
                                        Border::new()
                                            .vertical_alignment(VerticalAlignment::Center)
                                            .maybe_content(controls::status_mark(
                                                crate::controls::StatusTone::Attention,
                                                tokens::layout::DOT,
                                            ))
                                            .into(),
                                    ),
                                    Some(
                                        controls::body(text.clone())
                                            .grid_column(1)
                                            .vertical_alignment(VerticalAlignment::Center)
                                            .text_wrapping(TextWrapping::Wrap)
                                            .is_text_selection_enabled(true)
                                            .into(),
                                    ),
                                    queue,
                                    Some(
                                        controls::icon_button()
                                            .grid_column(3)
                                            .automation_name("Dismiss")
                                            .on_click(
                                                context.message(Message::Shell(
                                                    ShellMsg::AlertDismissed,
                                                )),
                                            )
                                            .content(controls::icon(controls::glyph::CLOSE))
                                            .into(),
                                    ),
                                ])),
                        )
                        .into(),
                )
            }
            (None, None) => self
                .archived_notice(context)
                .or_else(|| self.loss_notice(context)),
        };
        // Waiting for the owner: the decision panel takes the composer's
        // place; otherwise the hold strip and the workers line sit above
        // the composer.
        let composer = match self.decision_panel(context) {
            Some(panel) if !home => panel,
            _ => {
                let above: Vec<KeyedView> = [
                    self.hold_strip(context).map(|strip| ("strip", strip)),
                    self.chat
                        .sign_in_status
                        .as_ref()
                        .filter(|(epoch, _)| *epoch == self.chat.epoch)
                        .map(|(_, note)| ("sign-in", page_ui::quiet(note))),
                    self.workers_line().map(|line| ("workers", line)),
                ]
                .into_iter()
                .flatten()
                .map(|(key, view)| KeyedView::new(key, view))
                .collect();
                let composer = self.composer_view(context);
                if home || above.is_empty() {
                    composer
                } else {
                    StackPanel::new()
                        .grid_row(5)
                        .children((
                            StackPanel::new()
                                .column(tokens::layout::READING_WIDTH, tokens::spacing::SM, 0.0)
                                .spacing(tokens::spacing::SM)
                                .keyed_children(above),
                            composer,
                        ))
                        .into()
                }
            }
        };
        // Home: the question, the notice, the composer and the suggestions
        // in one column over the (empty) transcript.
        if home {
            let home = self.home_view(alert, composer, context);
            return Grid::new()
                .rows([
                    GridLength::Auto,
                    GridLength::STAR,
                    GridLength::Auto,
                    GridLength::Auto,
                    GridLength::Auto,
                    GridLength::Auto,
                ])
                .keyed_children(
                    header
                        .map(|header| KeyedView::new("header", header))
                        .into_iter()
                        .chain([
                            KeyedView::new("transcript", transcript),
                            KeyedView::new("home", home),
                        ]),
                )
                .into();
        }

        // The live line under the header (Reconnecting, Live updates
        // stopped), in the transcript's row over its top.
        let live = Border::new()
            .grid_row(1)
            .vertical_alignment(VerticalAlignment::Top)
            .maybe_content(self.live_line(context));
        // Rows: the header, the transcript, (spare), (spare), the notice,
        // the composer or the decision panel (its popovers are flyouts).
        Grid::new()
            .rows([
                GridLength::Auto,
                GridLength::STAR,
                GridLength::Auto,
                GridLength::Auto,
                GridLength::Auto,
                GridLength::Auto,
            ])
            .keyed_children(
                [
                    header.map(|header| KeyedView::new("header", header)),
                    Some(KeyedView::new("transcript", transcript)),
                    cover.map(|cover| KeyedView::new("cover", cover)),
                    Some(KeyedView::new("live", live)),
                    alert.map(|alert| KeyedView::new("alert", alert)),
                    Some(KeyedView::new("composer", composer)),
                ]
                .into_iter()
                .flatten(),
            )
            .into()
    }
}

/// The Home cards' grid: equal columns of one height, or one full-width
/// card per line in a narrow main area.
fn cards_grid(narrow: bool, count: usize) -> Grid {
    if narrow {
        Grid::new()
            .rows(vec![GridLength::Auto; count])
            .row_spacing(tokens::spacing::SM)
    } else {
        Grid::new()
            .columns(vec![GridLength::STAR; count])
            .column_spacing(tokens::spacing::SM)
    }
}

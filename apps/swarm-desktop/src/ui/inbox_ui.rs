//! The Owner inbox (#870) as a page (`Inbox.dc.html`): Swarm runs Agents
//! by itself and the owner takes part through this one decision queue.
//! A group filter with counts, Select with Apply recommended and Snooze
//! (a revision-fenced batch with retained per-item receipts), restore
//! commands with Copy. `owner.inbox` items grouped by
//! kind, each with its subject, age and reason, the recommended action as
//! the filled button, the other offered choices and Snooze; every choice
//! goes to `owner.decide` bound to the revision shown, so a stale choice
//! comes back refused (`stale_item`), says why and reads the inbox again.
//! The per-kind counts in the navigation are `daemon.sidebar` `owner_inbox`,
//! read on the sidebar's cadence. Wire shapes:
//! [`eliot_core::api::OwnerInboxItem`] and friends; nothing here derives a
//! recommendation or a choice.

use std::collections::BTreeMap;

use super::*;
use eliot_core::api::{
    OwnerBulkDecideRequest, OwnerBulkDecideResponse, OwnerDecideRequest, OwnerDecideResponse,
    OwnerInboxItem, OwnerInboxItemRef, OwnerInboxKind, OwnerInboxResponse, ProfileCommandIssue,
    auth_login::{AuthLoginResponse, AuthLoginStatus},
};

/// The choice that asks the daemon for its recommended action.
const RECOMMENDED: &str = "recommended";
const SNOOZE: &str = "snooze";
/// An inspection result is shown up to this many characters.
const MAX_RESULT_CHARS: usize = 4_000;

#[derive(Clone, Debug)]
pub(super) enum InboxMsg {
    /// Owner counts and executable diagnostics from the sidebar's status read.
    Status(Fallible<eliot_core::api::DaemonSidebarResponse>),
    /// One `owner.inbox` read (its sequence).
    Loaded(u64, Fallible<OwnerInboxResponse>),
    /// Decide an item: its reference as shown, the choice (`recommended`,
    /// an offered choice or `snooze`) and the button's words.
    Decide(OwnerInboxItemRef, String, String),
    /// Edit the Owner's reason for an item whose choices leave it open.
    Reason(OwnerInboxItemRef, String),
    /// Queue the shown harness sign-in directly through `auth.login`.
    AuthLogin(String, String),
    /// The direct sign-in result for one inbox revision.
    AuthLoginResult(String, Box<MutationResult<AuthLoginResponse>>),
    /// A decision's outcome: its ledger key, item cursor, choice and words.
    Decided(
        String,
        String,
        String,
        String,
        Box<MutationResult<OwnerDecideResponse>>,
    ),
    /// Open an item's Agent (an answer is given in its question form).
    OpenAgent(String),
    Refresh,
    NextPage,
    /// Show one group only (`None`: every group).
    Filter(Option<OwnerInboxKind>),
    /// Select several items (or stop selecting).
    SelectToggled,
    /// Check or uncheck one item (its cursor and revision).
    Selected(String, bool),
    /// Check or uncheck every item shown.
    SelectAll(bool),
    /// Review the exact choices the batch will submit.
    ApplyRecommended,
    /// The batch preview's answer.
    BulkConfirmed(bool),
    /// Snooze the selected items.
    BulkSnooze,
    BatchFinished(String, bool, Box<MutationResult<OwnerBulkDecideResponse>>),
    ReadPending,
    ApproveSelectedTasks,
    /// A choice from an item's menu: its cursor and revision, a unit
    /// separator, the choice.
    MenuPicked(String),
    /// Copy an item's restore commands.
    CopyCommands(String),
}

/// The last outcome of a decision on one item, in words.
#[derive(Clone, Debug)]
struct Outcome {
    text: String,
    error: bool,
}

struct DecisionBatch {
    request: OwnerBulkDecideRequest,
    outcomes: HashMap<String, BatchOutcome>,
    running: bool,
    read_after_reply: bool,
    read_after_connection: bool,
    task: Option<String>,
}

pub(super) struct BulkPreview {
    decisions: Vec<OwnerDecideRequest>,
    lines: Vec<String>,
    title: &'static str,
    destructive: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DecisionStatus {
    Accepted,
    Refused,
    Unknown,
}

struct BatchOutcome {
    status: DecisionStatus,
    text: String,
    pending: bool,
}

impl DecisionBatch {
    fn waiting(&self, decision: &OwnerDecideRequest) -> bool {
        self.outcomes
            .get(&decision.id)
            .is_none_or(|outcome| outcome.pending)
    }
}

impl BatchOutcome {
    fn refused(text: &str, uncertain: bool) -> Self {
        let (status, label) = if uncertain {
            (DecisionStatus::Unknown, "Outcome unknown.")
        } else {
            (DecisionStatus::Refused, "Refused.")
        };
        Self {
            status,
            text: format!("{label} {text}"),
            pending: uncertain,
        }
    }
}

fn decision_outcome(
    decision: &OwnerDecideRequest,
    reply: &MutationResult<OwnerBulkDecideResponse>,
    readback: bool,
) -> BatchOutcome {
    let result = match reply {
        Ok(reply) => reply,
        Err(error) => {
            // A transport or decoding failure cannot prove that the daemon
            // refused any individual item. Keep the original IDs for readback.
            return if !readback
                && crate::live::classify(&error.code) == crate::live::ErrorClass::Refused
            {
                BatchOutcome::refused(&error.user_message(), false)
            } else {
                BatchOutcome::refused(
                    "No confirmed response from Swarm. Read pending decisions.",
                    true,
                )
            };
        }
    };
    if let Some(outcome) = result
        .applied
        .iter()
        .find(|entry| entry.mutation_id == decision.id && entry.item == decision.item)
    {
        let text = match outcome.outcome.as_str() {
            "suppressed_by_cancel" => "Accepted, then superseded by cancellation.",
            "snoozed" => "Snoozed for this revision.",
            _ if outcome.pending => "Accepted. Awaiting the retained outcome.",
            _ => "Accepted.",
        };
        return BatchOutcome {
            status: DecisionStatus::Accepted,
            text: text.to_owned(),
            pending: outcome.pending,
        };
    }
    if let Some(outcome) = result
        .skipped
        .iter()
        .find(|entry| entry.mutation_id == decision.id && entry.item == decision.item)
    {
        return BatchOutcome::refused(
            &format!(
                "{}. Read the current item.",
                eliot_core::reason_words(&outcome.reason),
            ),
            false,
        );
    }
    let failure = result
        .failed
        .iter()
        .find(|entry| entry.mutation_id == decision.id && entry.item == decision.item);
    BatchOutcome::refused(
        failure.map_or("No exact receipt returned.", |entry| entry.message.as_str()),
        failure.is_none_or(|entry| entry.uncertain),
    )
}

const MAX_TRACKED_BATCHES: usize = 16;

#[derive(Default)]
pub(super) struct InboxState {
    /// Visible items by kind (`daemon.sidebar`).
    pub(super) counts: BTreeMap<OwnerInboxKind, usize>,
    pub(super) queued_commands_count: Option<usize>,
    pub(super) profile_command_issues: Vec<ProfileCommandIssue>,
    items: Vec<OwnerInboxItem>,
    /// The server cursor for the next page in blocker order.
    next: Option<String>,
    error: Option<String>,
    loaded: bool,
    /// Tags reads: an older read's reply is dropped.
    seq: u64,
    reading: bool,
    /// One mutation id per item revision and choice, kept after an
    /// uncertain outcome so choosing it again retries the same decision.
    ledger: MutationLedger,
    /// The Owner's reason per exact item revision (`cursor@revision`),
    /// frozen while a decision that carries it keeps its ID.
    reasons: HashMap<String, String>,
    /// Items (cursors) whose decision is running.
    deciding: HashSet<String>,
    /// Harness and revision pairs whose direct sign-in call is running.
    auth_signing: HashSet<String>,
    /// The last outcome per item cursor.
    outcomes: HashMap<String, Outcome>,
    /// The last direct sign-in outcome per harness and exact revision.
    auth_outcomes: HashMap<String, Outcome>,
    /// The last refusal, with its item's cursor: shown above the items
    /// once a read no longer lists that item (a stale choice), until the
    /// next decision.
    refusal: Option<(String, String)>,
    /// The group shown (`None`: all).
    filter: Option<OwnerInboxKind>,
    /// Several items are being selected, and which (cursor@revision).
    selecting: bool,
    selected: std::collections::BTreeSet<String>,
    pub(super) confirm: Option<BulkPreview>,
    batches: BTreeMap<String, DecisionBatch>,
    pub(super) task_outcome: Option<(String, String)>,
    /// Summary and individual receipts from the last bulk decision.
    bulk_result: Option<String>,
}

impl InboxState {
    /// Every visible item.
    pub(super) fn total(&self) -> usize {
        self.counts.values().sum()
    }
}

/// A kind's group title.
fn kind_title(kind: OwnerInboxKind) -> &'static str {
    match kind {
        OwnerInboxKind::HarnessRequest => "Questions and approvals",
        OwnerInboxKind::UnknownCommand => "Unconfirmed commands",
        OwnerInboxKind::UnknownTurn => "Unconfirmed turns",
        OwnerInboxKind::Hold => "Provider holds",
        OwnerInboxKind::HarnessCheck => "Harness checks",
        OwnerInboxKind::Agent => "Failed or lost Agents",
        OwnerInboxKind::BlockedGoal => "Blocked Goals",
        OwnerInboxKind::LaunchQueue => "Waiting launches",
        OwnerInboxKind::Stuck => "Stuck",
        OwnerInboxKind::Handoff => "Handoffs to check",
        OwnerInboxKind::WorkNotInGit => "Work not in Git",
        OwnerInboxKind::HarnessAuth => "Harness sign-in",
        OwnerInboxKind::ArtifactCapacity => "Artifact capacity",
        OwnerInboxKind::CleanupWorktrees => "Worktrees awaiting a decision",
        OwnerInboxKind::ProjectCheck => "Project checks with unknown outcome",
        OwnerInboxKind::TaskWait => "Waiting Tasks",
        OwnerInboxKind::TriggerWait => "Disabled triggers",
    }
}

/// An item's kind in a word or two, after its task ("· Request").
fn kind_word(kind: OwnerInboxKind) -> &'static str {
    match kind {
        OwnerInboxKind::HarnessRequest => "Request",
        OwnerInboxKind::UnknownCommand | OwnerInboxKind::UnknownTurn => "Outcome unknown",
        OwnerInboxKind::Hold => "Provider hold",
        OwnerInboxKind::HarnessCheck => "Harness check",
        OwnerInboxKind::Agent => "Failed or lost",
        OwnerInboxKind::BlockedGoal => "Goal blocked",
        OwnerInboxKind::LaunchQueue => "Waiting launch",
        OwnerInboxKind::Stuck => "Stuck",
        OwnerInboxKind::Handoff => "Handoff to check",
        OwnerInboxKind::WorkNotInGit => "Not in Git",
        OwnerInboxKind::HarnessAuth => "Sign-in",
        OwnerInboxKind::ArtifactCapacity => "Capacity",
        OwnerInboxKind::CleanupWorktrees => "Worktree cleanup",
        OwnerInboxKind::ProjectCheck => "Check outcome unknown",
        OwnerInboxKind::TaskWait => "Task wait",
        OwnerInboxKind::TriggerWait => "Disabled trigger",
    }
}

/// A kind's count in the navigation ("2 requests").
fn kind_count(kind: OwnerInboxKind, count: usize) -> String {
    let (one, many) = kind_nouns(kind);
    eliot_core::count_words(count as u64, one, many)
}

/// A kind's item in words, one and many ("unconfirmed command").
fn kind_nouns(kind: OwnerInboxKind) -> (&'static str, &'static str) {
    match kind {
        OwnerInboxKind::HarnessRequest => ("request", "requests"),
        OwnerInboxKind::UnknownCommand => ("unconfirmed command", "unconfirmed commands"),
        OwnerInboxKind::UnknownTurn => ("unconfirmed turn", "unconfirmed turns"),
        OwnerInboxKind::Hold => ("hold", "holds"),
        OwnerInboxKind::HarnessCheck => ("harness check", "harness checks"),
        OwnerInboxKind::Agent => ("failed or lost Agent", "failed or lost Agents"),
        OwnerInboxKind::BlockedGoal => ("blocked Goal", "blocked Goals"),
        OwnerInboxKind::LaunchQueue => ("waiting launch", "waiting launches"),
        OwnerInboxKind::Stuck => ("stuck", "stuck"),
        OwnerInboxKind::Handoff => ("handoff to check", "handoffs to check"),
        OwnerInboxKind::WorkNotInGit => ("item not in Git", "items not in Git"),
        OwnerInboxKind::TaskWait => ("waiting Task", "waiting Tasks"),
        OwnerInboxKind::TriggerWait => ("disabled trigger", "disabled triggers"),
        OwnerInboxKind::HarnessAuth => ("sign-in", "sign-ins"),
        OwnerInboxKind::ArtifactCapacity => ("capacity warning", "capacity warnings"),
        OwnerInboxKind::CleanupWorktrees => ("cleanup sweep", "cleanup sweeps"),
        OwnerInboxKind::ProjectCheck => (
            "project check with unknown outcome",
            "project checks with unknown outcomes",
        ),
    }
}

/// The navigation's counter: every kind with items, "Nothing waiting" else.
pub(super) fn counts_line(counts: &BTreeMap<OwnerInboxKind, usize>) -> String {
    let parts: Vec<String> = counts
        .iter()
        .filter(|(_, count)| **count > 0)
        .map(|(kind, count)| kind_count(*kind, *count))
        .collect();
    if parts.is_empty() {
        "Nothing waiting".to_owned()
    } else {
        parts.join(" · ")
    }
}

/// A choice's button words ("resume" → "Resume", "clear_hold" → "Clear hold").
fn task_approval(item: &OwnerInboxItem) -> Option<&eliot_core::api::OwnerAction> {
    if item.kind != OwnerInboxKind::TaskWait {
        return None;
    }
    item.choices.iter().find(|action| {
        (action.choice.starts_with("approve_") || action.choice == "approve")
            && action.confirmation.is_none()
            && action
                .args
                .as_object()
                .is_some_and(|args| args.values().all(|value| !value.is_null()))
    })
}

pub(super) fn choice_words(choice: &str) -> String {
    let words = choice.replace(['_', '.'], " ");
    let mut chars = words.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => words,
    }
}

/// The Agent an item is about, from its subject (`a12`, `a12:g1:…`).
fn subject_agent(subject: &str) -> Option<&str> {
    // A kind may lead its subject with words (`waiting:a4:g1`,
    // `handoff:agent:a1:1`).
    subject.split(':').find(|part| {
        part.strip_prefix('a').is_some_and(|digits| {
            !digits.is_empty() && digits.chars().all(|ch| ch.is_ascii_digit())
        })
    })
}

fn cursor(item: &OwnerInboxItemRef) -> String {
    format!("{}/{}", item.kind.as_str(), item.subject)
}

/// A choice the Owner must explain: the daemon leaves its `reason` open
/// (`command.resolve`, `turn.resolve`, `task.cancel`).
fn needs_reason(action: &eliot_core::api::OwnerAction) -> bool {
    action
        .args
        .get("reason")
        .is_some_and(serde_json::Value::is_null)
}

fn reason_ok(reason: &str) -> bool {
    !reason.trim().is_empty() && reason.len() <= 1024
}

impl DesktopApp {
    /// The audit cycles a blocked Goal's project allows: its launch
    /// policy's `budget.max_audits`, else the default.
    pub(super) fn agent_max_audits(&self, agent: &str) -> i64 {
        let project = match self
            .bound_detail()
            .ok()
            .filter(|detail| detail.agent == agent)
        {
            Some(detail) => Some(detail.project.clone()),
            None => self.find_agent(agent).map(|row| row.project_id.clone()),
        };
        project.map_or(crate::settings_model::DEFAULT_POLICY_AUDITS, |project| {
            self.settings.max_audits_of(&project)
        })
    }

    /// A blocked Goal's audit and continuation cycles (A10, its inbox
    /// item's `audit_history`): each cycle's auditor, the successor that
    /// continued the work and the auditor's text, four lines at most (the
    /// text stays selectable; the daemon bounds it).
    pub(super) fn goal_audits(&self, item: &OwnerInboxItem) -> Option<View> {
        let history = item
            .audit_history
            .as_deref()
            .filter(|history| !history.is_empty())?;
        let max = subject_agent(&item.subject)
            .map_or(crate::settings_model::DEFAULT_POLICY_AUDITS, |agent| {
                self.agent_max_audits(agent)
            });
        let rows: Vec<KeyedView> = history
            .iter()
            .map(|entry| {
                let mut head = format!(
                    "Audit {} of {max} \u{b7} {}",
                    entry.cycle,
                    self.agent_title(&entry.auditor)
                );
                if let Some(successor) = &entry.successor {
                    head.push_str(&format!(
                        " \u{b7} continued by {}",
                        self.agent_title(successor)
                    ));
                }
                KeyedView::new(
                    format!("audit:{}:{}", entry.cycle, entry.auditor),
                    StackPanel::new().spacing(tokens::spacing::XS).children((
                        controls::secondary(head.clone())
                            .text_trimming(TextTrimming::CharacterEllipsis),
                        controls::body(entry.text.clone())
                            .text_wrapping(TextWrapping::Wrap)
                            .text_trimming(TextTrimming::CharacterEllipsis)
                            .max_lines(4)
                            .is_text_selection_enabled(true)
                            .automation_name(format!("{head}: {}", entry.text)),
                    )),
                )
            })
            .collect();
        Some(
            StackPanel::new()
                .spacing(tokens::spacing::SM)
                .keyed_children(rows)
                .into(),
        )
    }

    pub(super) fn inbox_update(&mut self, msg: InboxMsg, context: &ComponentContext<Self>) {
        match msg {
            InboxMsg::Status(Ok(status)) => {
                let before = self.panel_counts();
                self.inbox.counts = status.owner_inbox;
                self.inbox.queued_commands_count = status.queued_commands_count;
                // A decision appeared or left: the open conversation's
                // panel reads the inbox again, and its goal (a blocked goal
                // is counted here, after the turn's last event).
                if self.panel_counts() != before {
                    self.refresh_chat(context);
                }
                self.inbox.profile_command_issues = status.profile_command_issues;
            }
            // Keep the inbox badges but don't present a stale queue as current.
            InboxMsg::Status(Err(_)) => self.inbox.queued_commands_count = None,
            InboxMsg::Loaded(seq, read) => {
                if seq != self.inbox.seq {
                    return;
                }
                let inbox = &mut self.inbox;
                inbox.reading = false;
                match read {
                    Ok(read) => {
                        inbox.next = read.next;
                        inbox.items = read.items;
                        inbox.error = None;
                        inbox.loaded = true;
                        let current: HashSet<_> = inbox.items.iter().map(selection_key).collect();
                        inbox.selected.retain(|key| current.contains(key));
                        let shown: HashSet<String> =
                            inbox.items.iter().map(OwnerInboxItem::cursor).collect();
                        inbox.outcomes.retain(|key, _| shown.contains(key));
                        let shown_auth: HashSet<String> = inbox
                            .items
                            .iter()
                            .filter(|item| item.kind == OwnerInboxKind::HarnessAuth)
                            .map(|item| format!("{}@{}", item.subject, item.revision))
                            .collect();
                        inbox
                            .auth_outcomes
                            .retain(|key, _| shown_auth.contains(key));
                        self.read_decisions_after_connection(context);
                    }
                    Err(error) => inbox.error = Some(error),
                }
            }
            InboxMsg::Decide(item, choice, words) => {
                if item.kind == OwnerInboxKind::TaskWait {
                    self.begin_decisions(
                        vec![OwnerDecideRequest {
                            id: client::new_mutation_id(),
                            item,
                            choice,
                            args: None,
                        }],
                        None,
                        context,
                    );
                    return;
                }
                let key = format!("{}@{}:{choice}", cursor(&item), item.revision);
                let at = cursor(&item);
                if self.inbox.deciding.contains(&at) {
                    return;
                }
                let Ok(data_dir) = self.data_dir.clone() else {
                    return;
                };
                let needs = self
                    .inbox
                    .items
                    .iter()
                    .find(|shown| shown.cursor() == at && shown.revision == item.revision)
                    .and_then(|shown| match choice.as_str() {
                        RECOMMENDED => shown.recommended.as_ref(),
                        choice => shown.choices.iter().find(|action| action.choice == choice),
                    })
                    .is_some_and(needs_reason);
                let args = if needs {
                    let Some(reason) = self
                        .inbox
                        .reasons
                        .get(&format!("{at}@{}", item.revision))
                        .filter(|reason| reason_ok(reason))
                    else {
                        return;
                    };
                    Some(serde_json::json!({ "reason": reason }))
                } else {
                    None
                };
                let id = self.inbox.ledger.id_for(&key);
                self.inbox.deciding.insert(at.clone());
                self.inbox.outcomes.remove(&at);
                self.inbox.refusal = None;
                let _task = context.spawn_background(move |_| {
                    let request = OwnerDecideRequest {
                        id,
                        item,
                        choice: choice.clone(),
                        args,
                    };
                    let result = client::block_on(client::owner_decide(&data_dir, &request));
                    Message::Inbox(InboxMsg::Decided(key, at, choice, words, Box::new(result)))
                });
            }
            InboxMsg::Reason(item, reason) => {
                let key = format!("{}@{}", cursor(&item), item.revision);
                if !self.reason_frozen(&key) {
                    self.inbox.reasons.insert(key, reason);
                }
            }
            InboxMsg::AuthLogin(harness, revision) => {
                let task = format!("{harness}@{revision}");
                if self.inbox.auth_signing.contains(&task) {
                    return;
                }
                let Ok(data_dir) = self.data_dir.clone() else {
                    return;
                };
                self.inbox.auth_signing.insert(task.clone());
                self.inbox.auth_outcomes.remove(&task);
                let _task = context.spawn_background(move |_| {
                    let result = client::block_on(client::auth_login(
                        &data_dir,
                        &harness,
                        Some(revision.clone()),
                    ));
                    Message::Inbox(InboxMsg::AuthLoginResult(task, Box::new(result)))
                });
            }
            InboxMsg::AuthLoginResult(task, result) => {
                self.inbox.auth_signing.remove(&task);
                let outcome = match *result {
                    Ok(response) => Outcome {
                        text: match response.status {
                            AuthLoginStatus::Queued => "Sign-in requested.".to_owned(),
                            AuthLoginStatus::Open => "A sign-in window is already open.".to_owned(),
                            AuthLoginStatus::Cooldown => {
                                "Sign-in is cooling down. Try again later.".to_owned()
                            }
                            AuthLoginStatus::Unknown => {
                                "Sign-in outcome unknown. Complete sign-in with the vendor."
                                    .to_owned()
                            }
                        },
                        error: false,
                    },
                    Err(error) => Outcome {
                        text: error.user_message(),
                        error: true,
                    },
                };
                self.inbox.auth_outcomes.insert(task, outcome);
                self.read_inbox(context);
                self.read_inbox_counts(context);
            }
            InboxMsg::Decided(key, at, choice, words, result) => {
                let subject = at
                    .split_once('/')
                    .map_or(at.as_str(), |(_, subject)| subject);
                let subject = match subject_agent(subject) {
                    Some(agent) => self.agent_title(agent),
                    None => subject.to_owned(),
                };
                let inbox = &mut self.inbox;
                inbox.deciding.remove(&at);
                inbox.ledger.settle(&key, &result);
                let outcome = match *result {
                    Ok(reply) => {
                        if let Some((revision, _)) = key.rsplit_once(':') {
                            inbox.reasons.remove(revision);
                        }
                        let text = if reply.snoozed {
                            "Snoozed until something new happens on it.".to_owned()
                        } else {
                            match reply.result {
                                Some(result) if choice == "inspect" => {
                                    let text =
                                        serde_json::to_string_pretty(&result).unwrap_or_default();
                                    if text.chars().count() > MAX_RESULT_CHARS {
                                        let shown: String =
                                            text.chars().take(MAX_RESULT_CHARS).collect();
                                        format!("{shown}\n…")
                                    } else {
                                        text
                                    }
                                }
                                _ => format!("{words}: done."),
                            }
                        };
                        Outcome { text, error: false }
                    }
                    // Uncertain: never a new decision on our own; the same
                    // choice retries this one (same mutation id).
                    Err(error) if crate::state::uncertain(&error) => Outcome {
                        text: format!(
                            "Not confirmed ({}). Choosing it again retries the same decision.",
                            error.user_message()
                        ),
                        error: true,
                    },
                    Err(error) => Outcome {
                        text: error.user_message(),
                        error: true,
                    },
                };
                if outcome.error {
                    inbox.refusal = Some((
                        at.clone(),
                        format!("{words} on {subject}: {}", outcome.text),
                    ));
                }
                inbox.outcomes.insert(at, outcome);
                // A decision or a refusal changes the queue: read it again.
                self.read_inbox(context);
                self.read_inbox_counts(context);
            }
            InboxMsg::OpenAgent(agent) => {
                self.monitor_update(MonitorMsg::RowOpened(agent), context);
            }
            InboxMsg::Refresh => {
                self.read_inbox(context);
                self.read_inbox_counts(context);
            }
            InboxMsg::NextPage => {
                if let Some(after) = self.inbox.next.clone().filter(|_| !self.inbox.reading) {
                    self.inbox.selected.clear();
                    self.read_inbox_page(Some(after), context);
                }
            }
            InboxMsg::Filter(kind) => self.inbox.filter = kind,
            InboxMsg::SelectToggled => {
                let inbox = &mut self.inbox;
                inbox.selecting = !inbox.selecting;
                if !inbox.selecting {
                    inbox.selected.clear();
                }
            }
            InboxMsg::Selected(key, on) => {
                if on {
                    self.inbox.selected.insert(key);
                } else {
                    self.inbox.selected.remove(&key);
                }
            }
            InboxMsg::SelectAll(on) => {
                let inbox = &mut self.inbox;
                let keys: Vec<String> = inbox
                    .items
                    .iter()
                    .filter(|item| inbox.filter.is_none_or(|kind| item.kind == kind))
                    .map(selection_key)
                    .collect();
                for key in keys {
                    if on {
                        inbox.selected.insert(key);
                    } else {
                        inbox.selected.remove(&key);
                    }
                }
            }
            InboxMsg::ApplyRecommended => self.prepare_bulk(RECOMMENDED, context),
            InboxMsg::BulkConfirmed(apply) => {
                if let Some(preview) = self.inbox.confirm.take()
                    && apply
                {
                    self.begin_decisions(preview.decisions, None, context);
                }
            }
            InboxMsg::BulkSnooze => self.prepare_bulk(SNOOZE, context),
            InboxMsg::ApproveSelectedTasks => self.prepare_bulk("approve", context),
            InboxMsg::ReadPending => self.read_pending_decisions(context),
            InboxMsg::BatchFinished(id, readback, result) => {
                self.finish_decision_batch(&id, readback, *result, context)
            }
            InboxMsg::MenuPicked(key) => {
                let Some((item_key, choice)) = key.split_once('\u{1f}') else {
                    return;
                };
                let Some(item) = self
                    .inbox
                    .items
                    .iter()
                    .find(|item| selection_key(item) == item_key)
                    .cloned()
                else {
                    return;
                };
                let agent = subject_agent(&item.subject).map(str::to_owned);
                let message = match (item.kind, choice, agent) {
                    (OwnerInboxKind::HarnessAuth, "sign_in", _) => {
                        InboxMsg::AuthLogin(item.subject, item.revision)
                    }
                    (_, "answer", Some(agent)) => InboxMsg::OpenAgent(agent),
                    _ => InboxMsg::Decide(
                        OwnerInboxItemRef {
                            kind: item.kind,
                            subject: item.subject,
                            revision: item.revision,
                        },
                        choice.to_owned(),
                        choice_words(choice),
                    ),
                };
                self.inbox_update(message, context);
            }
            InboxMsg::CopyCommands(text) => match crate::clipboard::set_text(&text) {
                Ok(()) => self.set_status("Restore commands copied.".to_owned()),
                Err(error) => self.alert(format!("Not copied: {error}")),
            },
        }
    }

    /// Read the first inbox page (in the sidebar's batch when one is being
    /// collected).
    pub(super) fn read_inbox(&mut self, context: &ComponentContext<Self>) {
        self.read_inbox_page(None, context);
    }

    fn read_inbox_page(&mut self, after: Option<String>, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        self.inbox.seq += 1;
        self.inbox.reading = true;
        let seq = self.inbox.seq;
        self.spawn_read(context, move || {
            let read = client::block_on(client::owner_inbox(&data_dir, after))
                .map_err(|error| error.user_message());
            ShellMsg::Inbox(InboxMsg::Loaded(seq, read))
        });
    }

    /// Read the per-kind counts for the navigation.
    pub(super) fn read_inbox_counts(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        self.spawn_read(context, move || {
            let read = client::block_on(client::sidebar_status(&data_dir))
                .map_err(|error| error.user_message());
            ShellMsg::Inbox(InboxMsg::Status(read))
        });
    }

    /// The reason of `key` (`cursor@revision`) is frozen while a decision
    /// that carries it keeps its ID: a retry resends the same arguments.
    fn reason_frozen(&self, key: &str) -> bool {
        self.inbox
            .items
            .iter()
            .filter(|item| format!("{}@{}", item.cursor(), item.revision) == key)
            .flat_map(|item| {
                let recommended = item
                    .recommended
                    .as_ref()
                    .filter(|action| needs_reason(action))
                    .map(|_| RECOMMENDED);
                item.choices
                    .iter()
                    .filter(|action| needs_reason(action))
                    .map(|action| action.choice.as_str())
                    .chain(recommended)
            })
            .any(|choice| self.inbox.ledger.contains(&format!("{key}:{choice}")))
    }

    pub(super) fn decision_waiting(&self, item: &OwnerInboxItemRef, choice: &str) -> bool {
        self.inbox.batches.values().any(|batch| {
            batch.request.decisions.iter().any(|decision| {
                batch.waiting(decision) && decision.item == *item && decision.choice == choice
            })
        })
    }

    pub(super) fn pending_task_read_enabled(&self, task: &str) -> Option<bool> {
        let mut batches = self
            .inbox
            .batches
            .values()
            .filter(|batch| batch.task.as_deref() == Some(task))
            .peekable();
        batches.peek()?;
        Some(batches.any(|batch| !batch.running))
    }

    pub(super) fn begin_decisions(
        &mut self,
        decisions: Vec<OwnerDecideRequest>,
        task: Option<String>,
        context: &ComponentContext<Self>,
    ) {
        if decisions.is_empty() || self.data_dir.is_err() {
            return;
        }
        let request = OwnerBulkDecideRequest {
            id: client::new_mutation_id(),
            items: Vec::new(),
            decisions,
            readback: false,
        };
        if let Err(error) = request.validate() {
            self.set_status(*error.message);
            return;
        }
        if self.inbox.batches.len() >= MAX_TRACKED_BATCHES {
            self.set_status("Read pending decisions before starting another batch.".to_owned());
            return;
        }
        if request
            .decisions
            .iter()
            .any(|decision| self.decision_waiting(&decision.item, &decision.choice))
        {
            self.set_status("This decision is awaiting readback.".to_owned());
            return;
        }
        let id = request.id.clone();
        self.inbox.batches.insert(
            id.clone(),
            DecisionBatch {
                outcomes: HashMap::new(),
                request,
                running: false,
                read_after_reply: false,
                read_after_connection: false,
                task,
            },
        );
        self.send_decision_batch(&id, false, context);
    }

    fn send_decision_batch(&mut self, id: &str, readback: bool, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let Some(batch) = self
            .inbox
            .batches
            .get_mut(id)
            .filter(|batch| !batch.running)
        else {
            return;
        };
        batch.running = true;
        batch.read_after_connection = false;
        let mut request = batch.request.clone();
        request.readback = readback;
        let _task = context.spawn_background(move |_| {
            let result = client::block_on(client::owner_decide_bulk(&data_dir, &request));
            Message::Inbox(InboxMsg::BatchFinished(
                request.id,
                readback,
                Box::new(result),
            ))
        });
    }

    pub(super) fn read_pending_decisions(&mut self, context: &ComponentContext<Self>) {
        for batch in self
            .inbox
            .batches
            .values_mut()
            .filter(|batch| batch.running)
        {
            batch.read_after_reply = true;
        }
        let ids: Vec<String> = self.inbox.batches.keys().cloned().collect();
        for id in ids {
            self.send_decision_batch(&id, true, context);
        }
    }

    /// A short outage can happen entirely between daemon health polls. A new
    /// committed read also proves the connection can carry readback.
    pub(super) fn read_decisions_after_connection(&mut self, context: &ComponentContext<Self>) {
        let waiting: Vec<_> = self
            .inbox
            .batches
            .iter()
            .filter(|(_, batch)| batch.read_after_connection && !batch.running)
            .map(|(id, _)| id.clone())
            .collect();
        for id in waiting {
            self.send_decision_batch(&id, true, context);
        }
    }

    fn finish_decision_batch(
        &mut self,
        id: &str,
        readback: bool,
        result: MutationResult<OwnerBulkDecideResponse>,
        context: &ComponentContext<Self>,
    ) {
        let Some(batch) = self.inbox.batches.get_mut(id) else {
            return;
        };
        batch.running = false;
        let read_after_reply = std::mem::take(&mut batch.read_after_reply);
        let (mut accepted, mut refused, mut unknown) = (0, 0, 0);
        let mut lines = Vec::new();
        for decision in &batch.request.decisions {
            if batch.waiting(decision) {
                let outcome = decision_outcome(decision, &result, readback);
                // Failure to read cannot undo a confirmed admission.
                if outcome.status != DecisionStatus::Unknown
                    || batch
                        .outcomes
                        .get(&decision.id)
                        .is_none_or(|previous| previous.status != DecisionStatus::Accepted)
                {
                    let at = cursor(&decision.item);
                    if !outcome.pending {
                        self.inbox
                            .selected
                            .remove(&format!("{at}@{}", decision.item.revision));
                    }
                    self.inbox.outcomes.insert(
                        at,
                        Outcome {
                            text: outcome.text.clone(),
                            error: outcome.status != DecisionStatus::Accepted,
                        },
                    );
                    batch.outcomes.insert(decision.id.clone(), outcome);
                }
            }
            let outcome = &batch.outcomes[&decision.id];
            match outcome.status {
                DecisionStatus::Accepted => accepted += 1,
                DecisionStatus::Refused => refused += 1,
                DecisionStatus::Unknown => unknown += 1,
            }
            let choice = choice_words(&decision.choice);
            lines.push(if batch.task.is_some() {
                format!("{choice} · {}", outcome.text)
            } else {
                format!("{} · {choice} · {}", decision.item.subject, outcome.text)
            });
        }
        let summary = format!("Accepted {accepted} · Refused {refused} · Unknown {unknown}");
        let pending = batch.outcomes.values().any(|outcome| outcome.pending);
        batch.read_after_connection = pending && (!readback || result.is_err());
        if let Some(task) = &batch.task {
            self.inbox.task_outcome = Some((task.clone(), lines.join("\n")));
        } else {
            self.inbox.bulk_result = Some(format!("{summary}\n{}", lines.join("\n")));
        }
        if !pending {
            self.inbox.batches.remove(id);
        } else if read_after_reply {
            self.send_decision_batch(id, true, context);
        }
        if !readback || result.is_ok() {
            self.read_inbox(context);
            self.read_inbox_counts(context);
            if self.main == Main::Task {
                self.read_task_detail(context);
            }
        }
    }

    fn prepare_bulk(&mut self, choice: &str, context: &ComponentContext<Self>) {
        let inbox = &self.inbox;
        if inbox.error.is_some() || inbox.batches.values().any(|batch| batch.running) {
            return;
        }
        let mut preview = BulkPreview {
            decisions: Vec::new(),
            lines: Vec::new(),
            title: if choice == "approve" {
                "Approve selected Tasks"
            } else {
                "Apply recommended"
            },
            destructive: false,
        };
        for item in inbox.items.iter().filter(|item| {
            inbox.filter.is_none_or(|kind| item.kind == kind)
                && inbox.selected.contains(&selection_key(item))
                && !inbox.deciding.contains(&item.cursor())
        }) {
            let action = match choice {
                SNOOZE if !item.has_unknown_outcome() => Some(SNOOZE),
                RECOMMENDED => item.recommended.as_ref().and_then(|action| {
                    (action.confirmation.is_none()
                        && !needs_reason(action)
                        && !matches!(action.choice.as_str(), "answer" | "sign_in"))
                    .then_some(action.choice.as_str())
                }),
                "approve" => task_approval(item).map(|action| action.choice.as_str()),
                _ => None,
            };
            let Some(action) = action else { continue };
            let reference = OwnerInboxItemRef {
                kind: item.kind,
                subject: item.subject.clone(),
                revision: item.revision.clone(),
            };
            if self.decision_waiting(&reference, action) {
                continue;
            }
            let name = subject_agent(&item.subject)
                .map_or_else(|| item.subject.clone(), |agent| self.agent_title(agent));
            preview
                .lines
                .push(format!("{} · {name}", choice_words(action)));
            preview.destructive |= action.contains("stop") || action.contains("delete");
            preview.decisions.push(OwnerDecideRequest {
                id: client::new_mutation_id(),
                item: reference,
                choice: action.to_owned(),
                args: None,
            });
        }
        if preview.decisions.is_empty() {
            self.set_status("No selected items allow this action.".to_owned());
        } else if choice == SNOOZE {
            self.begin_decisions(preview.decisions, None, context);
        } else {
            self.inbox.confirm = Some(preview);
        }
    }

    /// The Inbox page (`Inbox.dc.html`): the title and Select, the group
    /// filter with counts, the selection bar, then the items by group.
    pub(super) fn inbox_view(&self, context: &mut ViewContext<Self>) -> View {
        let inbox = &self.inbox;
        let mut items: Vec<KeyedView> = Vec::new();
        let selecting = inbox.selecting;
        items.push(KeyedView::new(
            format!("title:{selecting}"),
            page_ui::toolbar(
                page_ui::title("Inbox"),
                vec![KeyedView::new(
                    "select",
                    controls::segment(selecting)
                        .automation_name(if selecting {
                            "Select several items (on)"
                        } else {
                            "Select several items"
                        })
                        .on_click(context.message(Message::Inbox(InboxMsg::SelectToggled)))
                        .content(controls::chip_content(
                            Some(controls::glyph::CHECKLIST),
                            "Select",
                            false,
                        )),
                )],
            ),
        ));
        // The group filter: All and every group with items, with the
        // daemon's counts.
        let mut chips: Vec<KeyedView> = vec![KeyedView::new(
            format!("all:{}:{}", inbox.filter.is_none(), inbox.total()),
            page_ui::filter_chip(
                "All",
                Some(inbox.total()),
                inbox.filter.is_none(),
                None,
                context.message(Message::Inbox(InboxMsg::Filter(None))),
            ),
        )];
        for kind in OwnerInboxKind::ALL {
            let count = inbox.counts.get(&kind).copied().unwrap_or(0);
            if count == 0 && inbox.filter != Some(kind) {
                continue;
            }
            let selected = inbox.filter == Some(kind);
            chips.push(KeyedView::new(
                format!("{}:{selected}:{count}", kind.as_str()),
                page_ui::filter_chip(
                    kind_title(kind),
                    Some(count),
                    selected,
                    None,
                    context.message(Message::Inbox(InboxMsg::Filter(Some(kind)))),
                ),
            ));
        }
        items.push(KeyedView::new("filters", page_ui::chip_strip(chips)));
        let shown: Vec<&OwnerInboxItem> = inbox
            .items
            .iter()
            .filter(|item| inbox.filter.is_none_or(|kind| item.kind == kind))
            .collect();
        if selecting {
            items.push(KeyedView::new("bulk", self.inbox_bulk_bar(&shown, context)));
        }
        if !inbox.batches.is_empty() {
            items.push(KeyedView::new(
                "pending-decisions",
                controls::outlined()
                    .is_enabled(inbox.batches.values().any(|batch| !batch.running))
                    .on_click(context.message(Message::Inbox(InboxMsg::ReadPending)))
                    .content(controls::label("Read pending decisions")),
            ));
        }
        if let Some(result) = &inbox.bulk_result {
            items.push(KeyedView::new(
                format!("bulk-result:{result}"),
                controls::body(result.clone())
                    .automation_name(format!("Result: {result}"))
                    .text_wrapping(TextWrapping::Wrap)
                    .is_text_selection_enabled(true),
            ));
        }
        if let Some(error) = &inbox.error {
            items.push(KeyedView::new(
                "error",
                page_ui::read_failed(
                    format!("The inbox could not be read: {error}"),
                    "Read again",
                    !inbox.reading,
                    context.message(Message::Inbox(InboxMsg::Refresh)),
                ),
            ));
        }
        // A refused choice whose item the inbox no longer lists (a stale
        // choice): the daemon's words stay until the next decision.
        if let Some((at, text)) = inbox
            .refusal
            .as_ref()
            .filter(|(at, _)| !inbox.items.iter().any(|item| item.cursor() == *at))
        {
            items.push(KeyedView::new(
                format!("refusal:{at}"),
                page_ui::read_failed(
                    format!("This item changed. {text}"),
                    "Read again",
                    !inbox.reading,
                    context.message(Message::Inbox(InboxMsg::Refresh)),
                ),
            ));
        }
        if !inbox.loaded && inbox.error.is_none() {
            items.push(KeyedView::new(
                "reading",
                page_ui::quiet("Reading the inbox…"),
            ));
        } else if inbox.loaded && shown.is_empty() {
            items.push(KeyedView::new(
                "empty",
                page_ui::quiet(if inbox.next.is_some() {
                    "No matching items on this page."
                } else {
                    "Nothing waits for you."
                }),
            ));
        }
        for (priority, title) in [
            (0, "Blocking work"),
            (1, "Unresolved outcomes and work at risk"),
            (2, "Recommended actions"),
            (3, "Other decisions"),
        ] {
            let group: Vec<&OwnerInboxItem> = shown
                .iter()
                .copied()
                .filter(|item| item.page_key().0 == priority)
                .collect();
            if group.is_empty() {
                continue;
            }
            items.push(KeyedView::new(
                format!("priority:{priority}"),
                page_ui::group_heading(title),
            ));
            let rows: Vec<KeyedView> = group
                .into_iter()
                .map(|item| {
                    KeyedView::new(
                        format!("item:{}@{}", item.cursor(), item.revision),
                        self.inbox_item(item, context),
                    )
                })
                .collect();
            items.push(KeyedView::new(
                format!("list:{priority}"),
                StackPanel::new()
                    .spacing(tokens::spacing::ROW_GAP)
                    .keyed_children(rows),
            ));
        }
        if inbox.next.is_some() {
            items.push(KeyedView::new(
                "more",
                controls::text_button()
                    .is_enabled(!inbox.reading)
                    .on_click(context.message(Message::Inbox(InboxMsg::NextPage)))
                    .content(controls::label("Next page")),
            ));
        }
        page_ui::page("Owner inbox", tokens::page::WIDTH, items)
    }

    /// The selection bar (`.bulk`): select all, the count, Snooze and
    /// Apply recommended.
    fn inbox_bulk_bar(&self, shown: &[&OwnerInboxItem], context: &mut ViewContext<Self>) -> View {
        let inbox = &self.inbox;
        let selected = shown
            .iter()
            .filter(|item| inbox.selected.contains(&selection_key(item)))
            .count();
        let all = selected > 0 && selected == shown.len();
        let busy = inbox.error.is_some() || inbox.batches.values().any(|batch| batch.running);
        let approve = selected > 0
            && shown
                .iter()
                .filter(|item| inbox.selected.contains(&selection_key(item)))
                .all(|item| task_approval(item).is_some());
        Border::new()
            .background(ThemeBrush::CardBackground)
            .border_brush(ThemeBrush::CardStroke)
            .border_thickness(Thickness::uniform(tokens::layout::HAIRLINE))
            .corner_radius(tokens::radius::CONTAINER)
            .min_height(tokens::height::CONTROL + tokens::spacing::MD)
            .padding(Thickness::new(
                tokens::spacing::INSET,
                0.0,
                tokens::spacing::SM,
                0.0,
            ))
            .automation_name(format!("{selected} selected"))
            .content(
                Grid::new()
                    .columns([
                        GridLength::Auto,
                        GridLength::STAR,
                        GridLength::Auto,
                        GridLength::Auto,
                    ])
                    .column_spacing(tokens::spacing::INSET)
                    .children((
                        Grid::new().keyed_children(vec![KeyedView::new(
                            format!("all:{all}"),
                            CheckBox::new()
                                .is_checked(all)
                                .min_width(0.0)
                                .vertical_alignment(VerticalAlignment::Center)
                                .automation_name(format!("Select all {}", shown.len()))
                                .on_is_checked_changed(crate::views::check_changes(
                                    context.callback(|on: bool| {
                                        Message::Inbox(InboxMsg::SelectAll(on))
                                    }),
                                )),
                        )]),
                        controls::text(
                            if busy {
                                format!("Deciding {selected}…")
                            } else {
                                format!("{selected} selected")
                            },
                            tokens::page::HEADING,
                        )
                        .grid_column(1)
                        .vertical_alignment(VerticalAlignment::Center),
                        controls::text_button()
                            .grid_column(2)
                            .is_enabled(selected > 0 && !busy)
                            .automation_name(format!("Snooze {selected} selected"))
                            .on_click(context.message(Message::Inbox(InboxMsg::BulkSnooze)))
                            .content(controls::label("Snooze")),
                        controls::filled()
                            .grid_column(3)
                            .is_enabled(selected > 0 && !busy)
                            .automation_name(if approve {
                                format!("Approve {selected} selected Tasks")
                            } else {
                                format!("Apply the recommended action to {selected} selected")
                            })
                            .on_click(context.message(Message::Inbox(if approve {
                                InboxMsg::ApproveSelectedTasks
                            } else {
                                InboxMsg::ApplyRecommended
                            })))
                            .content(controls::label(if approve {
                                "Approve selected"
                            } else {
                                "Apply recommended"
                            })),
                    )),
            )
            .into()
    }

    /// The preview and submit button share the same frozen batch.
    pub(super) fn inbox_confirmation(
        &self,
        context: &mut ViewContext<Self>,
    ) -> Option<ContentDialog> {
        let preview = self.inbox.confirm.as_ref()?;
        let lines: Vec<KeyedView> = preview
            .lines
            .iter()
            .enumerate()
            .map(|(index, line)| {
                KeyedView::new(
                    index,
                    controls::body(line).text_wrapping(TextWrapping::Wrap),
                )
            })
            .collect();
        let apply = if preview.destructive {
            controls::destructive()
        } else {
            controls::filled()
        };
        Some(super::dialog_ui::surface(
            context,
            self.dialog.epoch,
            preview.title.to_owned(),
            StackPanel::new()
                .spacing(tokens::spacing::XS)
                .keyed_children(lines)
                .into(),
            super::dialog_ui::actions(
                controls::text_button()
                    .element_ref(&self.dialog.close)
                    .automation_name("Cancel")
                    .on_click(context.message(Message::Inbox(InboxMsg::BulkConfirmed(false))))
                    .content(controls::label("Cancel"))
                    .into(),
                View::from(
                    apply
                        .element_ref(&self.dialog.primary)
                        .automation_name("Apply reviewed decisions")
                        .on_click(context.message(Message::Inbox(InboxMsg::BulkConfirmed(true))))
                        .content(controls::label("Apply")),
                ),
            ),
            tokens::layout::DIALOG_WIDTH,
        ))
    }

    /// One item (`.ibx`): its check while selecting, the task and kind,
    /// the reason in one line, its age, the recommended action with the
    /// other choices in its menu, Snooze; then the restore commands with
    /// Copy, a reason field, and the last outcome.
    fn inbox_item(&self, item: &OwnerInboxItem, context: &mut ViewContext<Self>) -> View {
        let inbox = &self.inbox;
        let at = item.cursor();
        let auth_task = format!("{}@{}", item.subject, item.revision);
        let busy = inbox.deciding.contains(&at)
            || (item.kind == OwnerInboxKind::HarnessAuth
                && inbox.auth_signing.contains(&auth_task));
        let agent = subject_agent(&item.subject);
        let task_id = item.choices.iter().find_map(|choice| {
            if choice.method.starts_with("task.") {
                choice.args["task_id"].as_str()
            } else {
                None
            }
        });
        // The Agent's name, else the kind in words; the raw subject (an id)
        // stays under the reason as secondary text.
        let mut subject = match agent {
            Some(agent) => self.agent_title(agent),
            None => choice_words(kind_nouns(item.kind).0),
        };
        if let Some(group) = item.group.as_ref().filter(|group| group.affected > 1) {
            subject.push_str(&format!(" · {} affected", group.affected));
        }
        let age = crate::nav::short_age(item.age_ms, 0);
        let reason = choice_words(&eliot_core::reason_words(&item.reason));
        let kind = kind_word(item.kind);
        let reference = OwnerInboxItemRef {
            kind: item.kind,
            subject: item.subject.clone(),
            revision: item.revision.clone(),
        };
        let decide = |choice: &str, words: &str| {
            let (reference, choice, words) =
                (reference.clone(), choice.to_owned(), words.to_owned());
            context.message(Message::Inbox(InboxMsg::Decide(reference, choice, words)))
        };
        let reason_key = format!("{at}@{}", item.revision);
        let owner_reason = inbox.reasons.get(&reason_key).cloned().unwrap_or_default();
        let explained = reason_ok(&owner_reason);
        let open_reason = |choice: &str| {
            item.choices
                .iter()
                .chain(item.recommended.as_ref())
                .any(|action| action.choice == choice && needs_reason(action))
        };

        // The main action: the recommended one, else the restore commands'
        // Copy, else the first choice.
        let mut actions: Vec<KeyedView> = Vec::new();
        let recommended = item
            .recommended
            .as_ref()
            .filter(|_| task_id.is_none())
            .map(|action| action.choice.as_str());
        let main_click = |choice: &str| -> (String, Callback<()>) {
            let words = choice_words(choice);
            match (item.kind, choice, agent) {
                (OwnerInboxKind::HarnessAuth, "sign_in", _) => (
                    "Sign in".to_owned(),
                    context.message(Message::Inbox(InboxMsg::AuthLogin(
                        item.subject.clone(),
                        item.revision.clone(),
                    ))),
                ),
                (_, "answer", Some(agent)) => (
                    format!("{words}…"),
                    context.message(Message::Inbox(InboxMsg::OpenAgent(agent.to_owned()))),
                ),
                _ if Some(choice) == recommended => (words.clone(), decide(RECOMMENDED, &words)),
                _ => (words.clone(), decide(choice, &words)),
            }
        };
        let others: Vec<&str> = item
            .choices
            .iter()
            .filter(|_| task_id.is_none())
            .map(|choice| choice.choice.as_str())
            .filter(|choice| Some(*choice) != recommended)
            .collect();
        let primary = recommended.or_else(|| {
            item.instructions
                .is_none()
                .then(|| others.first().copied())
                .flatten()
        });
        if let Some(choice) = primary {
            let (label, click) = main_click(choice);
            let enabled = !busy && (explained || !open_reason(choice));
            actions.push(KeyedView::new(
                format!("main:{choice}"),
                // The recommended action is the accent button; without a
                // recommendation every choice is a default button, so none
                // reads as Swarm's advice.
                if recommended == Some(choice) {
                    controls::filled()
                } else {
                    controls::outlined()
                }
                .is_enabled(enabled)
                .automation_name(format!(
                    "{label}{}: {subject}",
                    if recommended == Some(choice) {
                        " (recommended)"
                    } else {
                        ""
                    }
                ))
                .on_click(click)
                .content(controls::label(&label)),
            ));
        }
        if let Some(commands) = &item.instructions {
            actions.push(KeyedView::new(
                "copy",
                controls::outlined()
                    .automation_name(format!("Copy restore commands: {subject}"))
                    .on_click(
                        context.message(Message::Inbox(InboxMsg::CopyCommands(commands.clone()))),
                    )
                    .content(controls::icon_label(
                        controls::glyph::COPY,
                        "Copy restore commands",
                    )),
            ));
        }
        let menu_choices: Vec<&str> = others
            .iter()
            .copied()
            .filter(|choice| Some(*choice) != primary)
            .collect();
        if !menu_choices.is_empty() {
            let menu: Vec<MenuItem> = menu_choices
                .iter()
                .map(|choice| {
                    let (label, _) = main_click(choice);
                    let key = format!("{at}@{}\u{1f}{choice}", item.revision);
                    if busy || (open_reason(choice) && !explained) {
                        MenuItem::disabled(key, label)
                    } else {
                        MenuItem::item(key, label)
                    }
                })
                .collect();
            actions.push(KeyedView::new(
                format!("menu:{}:{busy}:{explained}", menu_choices.join(",")),
                controls::icon_button()
                    .automation_name(format!("Other options: {subject}"))
                    .content(controls::icon(controls::glyph::CHEVRON_DOWN))
                    .menu(Menu::new(
                        menu,
                        crate::views::menu_keys(
                            context
                                .callback(|key: String| Message::Inbox(InboxMsg::MenuPicked(key))),
                        ),
                    )),
            ));
        }
        if item
            .envelope
            .as_ref()
            .is_some_and(|envelope| !envelope.seen)
        {
            actions.push(KeyedView::new(
                "acknowledge",
                controls::outlined()
                    .is_enabled(!busy)
                    .automation_name(format!("Acknowledge notification: {subject}"))
                    .on_click(decide("acknowledge", "Acknowledge"))
                    .content(controls::label("Acknowledge")),
            ));
        }
        actions.push(KeyedView::new(
            "snooze",
            controls::icon_button()
                .is_enabled(!busy && !item.has_unknown_outcome())
                .automation_name(format!("Snooze: {subject}"))
                .on_click(decide(SNOOZE, "Snooze"))
                .content(controls::icon(controls::glyph::SNOOZE)),
        ));

        let mut columns = vec![GridLength::STAR, GridLength::Auto, GridLength::Auto];
        let mut cells: Vec<KeyedView> = Vec::new();
        let offset = if inbox.selecting {
            columns.insert(0, GridLength::Auto);
            let key = selection_key(item);
            let checked = inbox.selected.contains(&key);
            cells.push(KeyedView::new(
                format!("check:{checked}"),
                CheckBox::new()
                    .is_checked(checked)
                    .min_width(0.0)
                    .vertical_alignment(VerticalAlignment::Center)
                    .automation_name(format!("Select {subject} · {kind}"))
                    .on_is_checked_changed(crate::views::check_changes(context.callback(
                        move |on: bool| Message::Inbox(InboxMsg::Selected(key.clone(), on)),
                    ))),
            ));
            1
        } else {
            0
        };
        let title: View = match (task_id, agent) {
            (Some(task), _) => controls::inline_button()
                .automation_name(format!("Open Task {task}"))
                .on_click(context.message(Message::Shell(ShellMsg::Task(
                    super::task_ui::TaskMsg::Open(task.to_owned()),
                ))))
                .content(
                    controls::text(format!("{subject} · {kind}"), tokens::page::HEADING)
                        .text_trimming(TextTrimming::CharacterEllipsis),
                )
                .into(),
            // As tall as its line and starting where the reason under it
            // starts.
            (None, Some(agent)) => controls::inline_button()
                .automation_name(format!("Open {subject}"))
                .on_click(context.message(Message::Inbox(InboxMsg::OpenAgent(agent.to_owned()))))
                .content(
                    controls::text(format!("{subject} · {kind}"), tokens::page::HEADING)
                        .text_trimming(TextTrimming::CharacterEllipsis),
                )
                .into(),
            (None, None) => controls::text(format!("{subject} · {kind}"), tokens::page::HEADING)
                .text_trimming(TextTrimming::CharacterEllipsis)
                .into(),
        };
        let mut text: Vec<KeyedView> = vec![
            KeyedView::new("title", title),
            KeyedView::new(
                "reason",
                controls::secondary(reason.clone())
                    .text_trimming(TextTrimming::CharacterEllipsis)
                    .tooltip(match &item.detail {
                        Some(detail) => format!("{reason}\n{detail}"),
                        None => reason.clone(),
                    }),
            ),
        ];
        text.push(KeyedView::new(
            "id",
            controls::secondary(item.subject.clone())
                .text_trimming(TextTrimming::CharacterEllipsis)
                .is_text_selection_enabled(true)
                .automation_name(format!("ID {}", item.subject)),
        ));
        if let Some(audits) = self.goal_audits(item) {
            text.push(KeyedView::new("audits", audits));
        }
        if let Some(wait) = item.owner_wait() {
            let mut next = wait.next_step.clone();
            if let Some(at) = wait.next_at_ms {
                next.push_str(&format!("\nDue {}", crate::config_view::local_time(at)));
            }
            if let Some(action) = &wait.owner_action {
                next.push('\n');
                next.push_str(action);
            }
            text.push(KeyedView::new(
                "wait",
                controls::secondary(next)
                    .text_wrapping(TextWrapping::Wrap)
                    .is_text_selection_enabled(true),
            ));
        }
        if let Some(commands) = &item.instructions {
            text.push(KeyedView::new(
                "commands",
                controls::secondary(commands.clone())
                    .text_wrapping(TextWrapping::Wrap)
                    .is_text_selection_enabled(true)
                    .automation_name(format!("Commands to run: {subject}")),
            ));
        }
        if item
            .choices
            .iter()
            .chain(item.recommended.as_ref())
            .any(needs_reason)
        {
            text.push(KeyedView::new(
                "reason-field",
                controls::field()
                    .text(owner_reason)
                    .is_enabled(!self.reason_frozen(&reason_key))
                    .placeholder_text("Why you choose this outcome (required)")
                    .automation_name(format!("Reason for your decision: {subject}"))
                    .on_text_changed(crate::views::text_edits(context.callback({
                        let reference = reference.clone();
                        move |text| Message::Inbox(InboxMsg::Reason(reference.clone(), text))
                    }))),
            ));
        }
        let visible_outcome = if item.kind == OwnerInboxKind::HarnessAuth {
            inbox.auth_outcomes.get(&auth_task)
        } else {
            inbox.outcomes.get(&at)
        };
        match visible_outcome {
            Some(outcome) => {
                let line = controls::secondary(outcome.text.clone())
                    .text_wrapping(TextWrapping::Wrap)
                    .is_text_selection_enabled(true)
                    .automation_name(format!("Outcome: {}", outcome.text));
                text.push(KeyedView::new(
                    "outcome",
                    if outcome.error {
                        line.foreground(ThemeBrush::SystemCritical)
                    } else {
                        line
                    },
                ));
            }
            None if busy && item.kind == OwnerInboxKind::HarnessAuth => {
                text.push(KeyedView::new(
                    "outcome",
                    controls::secondary("Requesting sign-in…"),
                ));
            }
            None if busy => text.push(KeyedView::new("outcome", controls::secondary("Deciding…"))),
            None => {}
        }
        cells.push(KeyedView::new(
            "text",
            StackPanel::new()
                .grid_column(offset)
                .vertical_alignment(VerticalAlignment::Center)
                .keyed_children(text),
        ));
        cells.push(KeyedView::new(
            "age",
            page_ui::age(age.clone()).grid_column(offset + 1),
        ));
        cells.push(KeyedView::new(
            "actions",
            StackPanel::new()
                .grid_column(offset + 2)
                .orientation(Orientation::Horizontal)
                .spacing(tokens::spacing::XS)
                .vertical_alignment(VerticalAlignment::Center)
                .keyed_children(actions),
        ));
        let selected = inbox.selecting && inbox.selected.contains(&selection_key(item));
        Border::new()
            .background(if selected {
                ThemeBrush::AccentText
            } else {
                ThemeBrush::CardBackground
            })
            .corner_radius(tokens::radius::CONTAINER)
            .min_height(tokens::height::CONTROL + tokens::spacing::MD)
            .padding(Thickness::new(
                tokens::spacing::INSET,
                tokens::spacing::CHIP_GAP,
                tokens::spacing::SM,
                tokens::spacing::CHIP_GAP,
            ))
            .automation_name(format!("{subject} · {kind}: {reason}, {age}"))
            .content(
                Grid::new()
                    .columns(columns)
                    .column_spacing(tokens::spacing::INSET)
                    .keyed_children(cells),
            )
            .into()
    }
}

/// An item's selection key: its cursor and the revision shown.
fn selection_key(item: &OwnerInboxItem) -> String {
    format!("{}@{}", item.cursor(), item.revision)
}

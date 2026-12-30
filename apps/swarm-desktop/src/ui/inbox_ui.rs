//! The Owner inbox (#870) as a page (`Inbox.dc.html`): Swarm runs Agents
//! by itself and the owner takes part through this one decision queue.
//! A group filter with counts, Select with Apply recommended and Snooze
//! (a revision-fenced batch with retained per-item receipts), restore
//! commands with Copy. `owner.inbox` items grouped by
//! kind, each with its subject, age and reason, the recommended action as
//! the filled button, the other offered choices and Snooze; every choice
//! is bound to the revision shown, so a stale choice
//! comes back refused (`stale_item`), says why and reads the inbox again.
//! The per-kind counts in the navigation are `daemon.sidebar` `owner_inbox`,
//! refreshed by the fleet subscription. Wire shapes:
//! [`eliot_core::api::OwnerInboxItem`] and friends; nothing here derives a
//! recommendation or a choice.

use std::collections::BTreeMap;

use super::*;
use crate::feed::DecisionReceipt;
use eliot_core::api::{
    OwnerBulkDecideRequest, OwnerBulkDecideResponse, OwnerDecideRequest, OwnerDecideResponse,
    OwnerInboxItem, OwnerInboxItemRef, OwnerInboxKind, OwnerInboxRequest, OwnerInboxResponse,
    ProfileCommandIssue,
    auth_login::{AuthLoginRequest, AuthLoginResponse, AuthLoginStatus},
};

/// The choice that asks the daemon for its recommended action.
const RECOMMENDED: &str = "recommended";
const SNOOZE: &str = "snooze";
/// An inspection result is shown up to this many characters.
const MAX_RESULT_CHARS: usize = 4_000;

impl From<InboxMsg> for Message {
    fn from(msg: InboxMsg) -> Self {
        Self::Inbox(msg)
    }
}

#[derive(Clone, Debug)]
pub(super) enum InboxMsg {
    /// Owner counts and executable diagnostics from the sidebar's status read.
    Status(Fallible<eliot_core::api::DaemonSidebarResponse>),
    Loaded(Fallible<OwnerInboxResponse>),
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
    BatchFinished(
        String,
        BatchOperation,
        Box<MutationResult<OwnerBulkDecideResponse>>,
    ),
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
    outcomes: HashMap<String, DecisionReceipt>,
    read: feed::Refresh,
    task: Option<String>,
}

#[derive(Clone, Debug)]
pub(super) enum BatchOperation {
    Submit,
    Read,
}

pub(super) struct BulkPreview {
    decisions: Vec<OwnerDecideRequest>,
    lines: Vec<String>,
    title: &'static str,
    destructive: bool,
}

impl DecisionBatch {
    fn waiting(&self, decision: &OwnerDecideRequest) -> bool {
        self.outcomes
            .get(&decision.id)
            .is_none_or(DecisionReceipt::pending)
    }

    fn pending(&self) -> bool {
        self.request.decisions.iter().any(|d| self.waiting(d))
    }

    fn summary(&self) -> String {
        let (mut accepted, mut refused, mut unknown) = (0, 0, 0);
        let mut lines = Vec::new();
        for decision in &self.request.decisions {
            let Some(outcome) = self.outcomes.get(&decision.id) else {
                continue;
            };
            match outcome {
                DecisionReceipt::Applied(_) => accepted += 1,
                DecisionReceipt::Refused(_) => refused += 1,
                DecisionReceipt::Unknown(_) | DecisionReceipt::Expired(_) => unknown += 1,
            }
            let choice = choice_words(&decision.choice);
            let text = display_receipt(outcome).text;
            lines.push(if self.task.is_some() {
                format!("{choice} · {text}")
            } else {
                format!("{} · {choice} · {text}", decision.item.subject)
            });
        }
        if self.task.is_none() {
            lines.insert(
                0,
                format!("Accepted {accepted} · Refused {refused} · Unknown {unknown}"),
            );
        }
        lines.join("\n")
    }
}

fn display_receipt(receipt: &DecisionReceipt) -> Outcome {
    let text = match receipt {
        DecisionReceipt::Applied(receipt) => match receipt.outcome.as_str() {
            "suppressed_by_cancel" => "Accepted, then superseded by cancellation.",
            "snoozed" => "Snoozed for this revision.",
            "auth_queued" => "Sign-in queued.",
            "auth_claimed" => "The desktop is opening the sign-in window.",
            "auth_open" => "Sign-in is open in the harness.",
            "auth_signed_in" => "Harness is signed in.",
            "auth_cooldown" => "Harness sign-in is cooling down.",
            "auth_closed" => "Harness sign-in is closed.",
            _ if receipt.pending => "Accepted. Outcome pending.",
            "applied" => "Applied.",
            _ => "Accepted.",
        }
        .to_owned(),
        DecisionReceipt::Unknown(text) | DecisionReceipt::Expired(text) => {
            format!("Outcome unknown. {text}")
        }
        DecisionReceipt::Refused(text) => format!("Refused. {text}"),
    };
    Outcome {
        text,
        error: !matches!(receipt, DecisionReceipt::Applied(_)),
    }
}

#[derive(Default)]
pub(super) struct InboxState {
    /// Visible items by kind (`daemon.sidebar`).
    pub(super) counts: BTreeMap<OwnerInboxKind, usize>,
    pub(super) queued_commands_count: Option<usize>,
    pub(super) profile_command_issues: Vec<ProfileCommandIssue>,
    page: Option<OwnerInboxResponse>,
    error: Option<String>,
    after: Option<String>,
    page_read: feed::Refresh,
    sidebar_read: feed::Refresh,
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
    /// The last outcome per exact item revision.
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
    /// The last completed batch on each surface. Display is derived from
    /// the same receipts used for readback, including per-item results.
    last_bulk: Option<DecisionBatch>,
    last_task: Option<DecisionBatch>,
}

impl InboxState {
    fn items(&self) -> &[OwnerInboxItem] {
        self.page.as_ref().map_or(&[], |page| &page.items)
    }

    fn next(&self) -> Option<&String> {
        self.page.as_ref()?.next.as_ref()
    }

    pub(super) fn decision_summary(&self, task: Option<&str>) -> Option<String> {
        let summaries: Vec<String> = self
            .batches
            .values()
            .rev()
            .chain(self.last_task.iter())
            .chain(self.last_bulk.iter())
            .filter(|batch| batch.task.as_deref() == task && !batch.outcomes.is_empty())
            .map(DecisionBatch::summary)
            .collect();
        (!summaries.is_empty()).then(|| summaries.join("\n\n"))
    }

    fn item_outcome(&self, item: &OwnerInboxItem) -> Option<Outcome> {
        self.batches
            .values()
            .rev()
            .chain(self.last_bulk.iter())
            .chain(self.last_task.iter())
            .find_map(|batch| {
                let decision = batch
                    .request
                    .decisions
                    .iter()
                    .find(|d| item.matches(&d.item))?;
                Some(batch.outcomes.get(&decision.id).map_or_else(
                    || Outcome {
                        text: "Deciding…".to_owned(),
                        error: false,
                    },
                    display_receipt,
                ))
            })
    }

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
        OwnerInboxKind::LaunchQueue => "Waiting launches",
        OwnerInboxKind::Stuck => "Stuck",
        OwnerInboxKind::Handoff => "Handoffs to check",
        OwnerInboxKind::WorkNotInGit => "Work not in Git",
        OwnerInboxKind::HarnessAuth => "Harness sign-in",
        OwnerInboxKind::CleanupWorktrees => "Worktrees awaiting a decision",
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
        OwnerInboxKind::LaunchQueue => "Waiting launch",
        OwnerInboxKind::Stuck => "Stuck",
        OwnerInboxKind::Handoff => "Handoff to check",
        OwnerInboxKind::WorkNotInGit => "Not in Git",
        OwnerInboxKind::HarnessAuth => "Sign-in",
        OwnerInboxKind::CleanupWorktrees => "Worktree cleanup",
        OwnerInboxKind::TaskWait => "Task wait",
        OwnerInboxKind::TriggerWait => "Disabled trigger",
    }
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
        OwnerInboxKind::LaunchQueue => ("waiting launch", "waiting launches"),
        OwnerInboxKind::Stuck => ("stuck", "stuck"),
        OwnerInboxKind::Handoff => ("handoff to check", "handoffs to check"),
        OwnerInboxKind::WorkNotInGit => ("item not in Git", "items not in Git"),
        OwnerInboxKind::TaskWait => ("waiting Task", "waiting Tasks"),
        OwnerInboxKind::TriggerWait => ("disabled trigger", "disabled triggers"),
        OwnerInboxKind::HarnessAuth => ("sign-in", "sign-ins"),
        OwnerInboxKind::CleanupWorktrees => ("cleanup sweep", "cleanup sweeps"),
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

/// One thing the owner can do: what happened in a sentence and the button
/// that does it. An item without such a button is not shown.
pub(super) struct Need {
    pub(super) key: String,
    pub(super) task: Option<String>,
    pub(super) title: String,
    pub(super) sentence: String,
    pub(super) age_ms: i64,
    pub(super) button: String,
    pub(super) message: Message,
    /// Where its row leads.
    pub(super) open: Message,
    /// The button was pressed.
    pub(super) busy: bool,
}

/// The Task an item is about.
fn item_task(item: &OwnerInboxItem) -> Option<String> {
    if item.kind != OwnerInboxKind::TaskWait {
        return None;
    }
    let ulid = |part: &&str| part.len() == 26 && part.bytes().all(|b| b.is_ascii_alphanumeric());
    item.recommended
        .iter()
        .chain(&item.choices)
        .find_map(|action| action.args.get("task_id")?.as_str().map(str::to_owned))
        .or_else(|| item.subject.split(':').find(ulid).map(str::to_owned))
}

/// The button and the sentence for one choice of an item.
fn need_words(item: &OwnerInboxItem, choice: &str) -> (&'static str, &'static str) {
    use OwnerInboxKind as Kind;
    match (item.kind, choice) {
        (_, "answer") => (
            "Answer",
            "The agent has a question and waits for your answer.",
        ),
        (_, "sign_in") => (
            "Sign in",
            "You are signed out. Sign in so that its agents can work again.",
        ),
        (Kind::HarnessRequest, _) => ("Approve", "The agent asks for your permission to go on."),
        (Kind::TaskWait, "resume_task") => (
            "Continue",
            "This task was stopped. Continue starts it from where it was.",
        ),
        (Kind::TaskWait, "edit_task_goal") => (
            "Change the task",
            "The task cannot go on as it is written. Change what you ask for.",
        ),
        (_, "keep_workspace") => (
            "Keep the files",
            "The work is over and its files are still there. Decide whether to keep them.",
        ),
        (_, "approve_removal") => (
            "Remove the files",
            "The work is over and its files are saved in Git. The copy on this computer can go.",
        ),
        (Kind::TaskWait, choice) if choice.starts_with("approve") => (
            "Approve",
            "The task waits for your approval. After it, the work goes on by itself.",
        ),
        (_, choice) if choice.starts_with("cancel") => {
            ("Discard", "This cannot go on by itself. Discard ends it.")
        }
        (Kind::Hold, _) => (
            "Work again",
            "The provider refused to work. When the cause is fixed, let its agents work again.",
        ),
        (Kind::Agent, _) => (
            "Try again",
            "The agent stopped with an error. Try again continues the chat.",
        ),
        (Kind::Stuck, _) => (
            "Check again",
            "Cleaning up after finished work did not end. Check again finishes it; no work is lost.",
        ),
        (Kind::WorkNotInGit, _) => (
            "Save the work",
            "An agent left work that is not saved in Git yet.",
        ),
        (Kind::TriggerWait, _) => ("Try again", "An automation is switched off after an error."),
        _ => (
            "Try again",
            "The last step ended without a clear result. Try again finds out and goes on.",
        ),
    }
}

impl DesktopApp {
    /// What waits for the owner, the longest first.
    pub(super) fn needs(&self) -> Vec<Need> {
        let mut needs: Vec<Need> = self
            .inbox
            .items()
            .iter()
            .filter_map(|item| self.need(item))
            .collect();
        needs.sort_by_key(|need| std::cmp::Reverse(need.age_ms));
        needs
    }

    fn need(&self, item: &OwnerInboxItem) -> Option<Need> {
        let quiet = |action: &&eliot_core::api::OwnerAction| {
            !["inspect", "reject", "pause"]
                .iter()
                .any(|word| action.choice.starts_with(word))
        };
        let action = item.recommended.iter().chain(&item.choices).find(quiet)?;
        let task = item_task(item);
        let agent = subject_agent(&item.subject);
        let title = match (&task, agent, item.kind) {
            (Some(task), ..) => self.task_title(task).unwrap_or("Task").to_owned(),
            (None, Some(agent), _) => self.agent_title(agent),
            (None, None, OwnerInboxKind::HarnessAuth | OwnerInboxKind::HarnessCheck) => {
                crate::picker::harness_label(&item.subject).to_owned()
            }
            (None, None, OwnerInboxKind::Stuck) => "Cleaning up".to_owned(),
            _ => kind_title(item.kind).to_owned(),
        };
        let reference = OwnerInboxItemRef {
            kind: item.kind,
            subject: item.subject.clone(),
            revision: item.revision.clone(),
        };
        let open_task =
            |task: &String| Message::Shell(ShellMsg::Task(task_ui::TaskMsg::Open(task.clone())));
        let open = match (&task, agent) {
            (Some(task), _) => open_task(task),
            (None, Some(agent)) => Message::Inbox(InboxMsg::OpenAgent(agent.to_owned())),
            (None, None) => Message::Shell(ShellMsg::PlaceOpened(page_ui::Place::Inbox)),
        };
        let (button, sentence) = need_words(item, &action.choice);
        // A choice that needs the owner's words or a second look is made
        // where the work is shown.
        let asks = action.confirmation.is_some()
            || action
                .args
                .as_object()
                .is_some_and(|args| args.values().any(serde_json::Value::is_null));
        let message = match action.choice.as_str() {
            "sign_in" => InboxMsg::AuthLogin(item.subject.clone(), item.revision.clone()).into(),
            "answer" => open.clone(),
            _ if asks => open.clone(),
            choice => {
                InboxMsg::Decide(reference.clone(), choice.to_owned(), button.to_owned()).into()
            }
        };
        Some(Need {
            key: item.cursor(),
            title,
            sentence: sentence.to_owned(),
            age_ms: item.age_ms,
            button: button.to_owned(),
            busy: self.inbox.deciding.contains(&cursor(&reference))
                || self.decision_waiting(&reference, &action.choice),
            message,
            open,
            task,
        })
    }

    pub(super) fn inbox_update(&mut self, msg: InboxMsg, context: &ComponentContext<Self>) {
        match msg {
            InboxMsg::Status(read) => {
                let again = self.inbox.sidebar_read.finish();
                if let Ok(status) = read {
                    let before = self.panel_counts();
                    self.inbox.counts = status.owner_inbox;
                    self.inbox.queued_commands_count = status.queued_commands_count;
                    // A decision appeared or left: the open conversation's
                    // panel reads the inbox again.
                    if self.panel_counts() != before {
                        self.refresh_chat(context);
                    }
                    self.inbox.profile_command_issues = status.profile_command_issues;
                } else {
                    self.inbox.queued_commands_count = None;
                }
                if again {
                    self.read_inbox_counts(context);
                }
            }
            InboxMsg::Loaded(read) => {
                let inbox = &mut self.inbox;
                let retired = inbox.page_read == feed::Refresh::Superseded;
                let again = inbox.page_read.finish();
                if retired {
                    self.refresh_inbox_page(context);
                    return;
                }
                match read {
                    Ok(read) => {
                        inbox.page = Some(read);
                        inbox.error = None;
                        let current: HashSet<_> = inbox.items().iter().map(selection_key).collect();
                        inbox.selected.retain(|key| current.contains(key));
                        inbox.outcomes.retain(|key, _| current.contains(key));
                        let shown_auth: HashSet<String> = inbox
                            .items()
                            .iter()
                            .filter(|item| item.kind == OwnerInboxKind::HarnessAuth)
                            .map(|item| format!("{}@{}", item.subject, item.revision))
                            .collect();
                        inbox
                            .auth_outcomes
                            .retain(|key, _| shown_auth.contains(key));
                    }
                    Err(error) => inbox.error = Some(error),
                }
                if again {
                    self.refresh_inbox_page(context);
                }
            }
            InboxMsg::Decide(item, choice, words) => {
                let Some(shown) = self.inbox.items().iter().find(|shown| shown.matches(&item))
                else {
                    return;
                };
                let action = match choice.as_str() {
                    RECOMMENDED => shown.recommended.as_ref(),
                    choice => shown.choices.iter().find(|action| action.choice == choice),
                };
                // A submitted command can outlive its card. Use the same concrete
                // choice as Apply recommended so both paths share the pending ID.
                if item.kind == OwnerInboxKind::TaskWait
                    || action.is_some_and(|action| action.method == "command.submit")
                {
                    let choice = action.map_or(choice, |action| action.choice.clone());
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
                let args = if action.is_some_and(needs_reason) {
                    let Some(reason) = self
                        .inbox
                        .reasons
                        .get(&format!("{at}@{}", item.revision))
                        .filter(|reason| reason_ok(reason))
                    else {
                        return;
                    };
                    Some(serde_json::json!({ "reason": reason }))
                } else if action.is_some_and(|a| a.method == "provider.clear_hold") {
                    Some(serde_json::json!({ "corrective_evidence": "owner_verified" }))
                } else {
                    None
                };
                let id = self.inbox.ledger.id_for(&key);
                self.inbox.deciding.insert(at.clone());
                self.inbox
                    .outcomes
                    .remove(&format!("{at}@{}", item.revision));
                self.inbox.refusal = None;
                let _task = context.spawn_background(move |_| {
                    let request = OwnerDecideRequest {
                        id,
                        item,
                        choice: choice.clone(),
                        args,
                    };
                    let result = client::block_on(async {
                        request.validate()?;
                        let reply: OwnerDecideResponse =
                            eliot_client::client_call_typed(&data_dir, "owner.decide", &request)
                                .await?;
                        Ok(reply)
                    });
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
                    let result = client::block_on(async {
                        let reply: AuthLoginResponse = eliot_client::client_call_typed(
                            &data_dir,
                            "auth.login",
                            &AuthLoginRequest {
                                harness,
                                revision: Some(revision),
                            },
                        )
                        .await?;
                        Ok(reply)
                    });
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
                let revision = key
                    .rsplit_once(':')
                    .map_or(key.as_str(), |(key, _)| key)
                    .to_owned();
                if outcome.error {
                    inbox.refusal = Some((
                        revision.clone(),
                        format!("{words} on {subject}: {}", outcome.text),
                    ));
                }
                inbox.outcomes.insert(revision, outcome);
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
                self.read_pending_decisions(context);
            }
            InboxMsg::NextPage => {
                if let Some(after) = self
                    .inbox
                    .next()
                    .cloned()
                    .filter(|_| !self.inbox.page_read.busy())
                {
                    self.inbox.selected.clear();
                    self.inbox.after = Some(after);
                    self.refresh_inbox_page(context);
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
                    .items()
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
            InboxMsg::BatchFinished(id, operation, result) => {
                self.finish_decision_batch(&id, operation, *result, context)
            }
            InboxMsg::MenuPicked(key) => {
                let Some((item_key, choice)) = key.split_once('\u{1f}') else {
                    return;
                };
                let Some(item) = self
                    .inbox
                    .items()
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

    pub(super) fn read_inbox(&mut self, context: &ComponentContext<Self>) {
        if self.inbox.after.take().is_some() {
            self.inbox.page_read.supersede();
        }
        self.refresh_inbox_page(context);
    }

    /// A wake keeps the page the Owner is inspecting. It cannot replace
    /// an in-flight Next with a concurrent first-page read.
    pub(super) fn refresh_inbox_page(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        if !self.inbox.page_read.begin() {
            return;
        }
        let after = self.inbox.after.clone();
        self.spawn_read(context, move || {
            let request = OwnerInboxRequest {
                after,
                limit: Some(OwnerInboxRequest::MAX_ROWS),
            };
            let read: Fallible<OwnerInboxResponse> = match request.effective_limit() {
                Err(error) => Err(error.user_message()),
                Ok(_) => client::block_on(eliot_client::client_call_typed(
                    &data_dir,
                    "owner.inbox",
                    &request,
                ))
                .map_err(|error| error.user_message()),
            };
            ShellMsg::Inbox(InboxMsg::Loaded(read))
        });
    }

    /// Read the per-kind counts for the navigation.
    pub(super) fn read_inbox_counts(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        if !self.inbox.sidebar_read.begin() {
            return;
        }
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
            .items()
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
        if request
            .decisions
            .iter()
            .any(|decision| self.decision_waiting(&decision.item, &decision.choice))
        {
            self.set_status("This decision is awaiting readback.".to_owned());
            return;
        }
        // An earlier Inspect result would otherwise mask the new receipt.
        for decision in &request.decisions {
            let item = &decision.item;
            self.inbox
                .outcomes
                .remove(&format!("{}@{}", cursor(item), item.revision));
        }
        let id = request.id.clone();
        self.inbox.batches.insert(
            id.clone(),
            DecisionBatch {
                outcomes: HashMap::new(),
                request,
                read: feed::Refresh::default(),
                task,
            },
        );
        self.send_decision_batch(&id, BatchOperation::Submit, context);
    }

    fn send_decision_batch(
        &mut self,
        id: &str,
        operation: BatchOperation,
        context: &ComponentContext<Self>,
    ) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let Some(batch) = self.inbox.batches.get_mut(id) else {
            return;
        };
        if !batch.read.begin() {
            return;
        }
        let mut request = batch.request.clone();
        // The original request also covers loss before the binding committed.
        request.readback = matches!(operation, BatchOperation::Read);
        let _task = context.spawn_background(move |_| {
            let result = client::block_on(async {
                request.validate()?;
                let reply: OwnerBulkDecideResponse =
                    eliot_client::client_call_typed(&data_dir, "owner.decide.bulk", &request)
                        .await?;
                Ok(reply)
            });
            Message::Inbox(InboxMsg::BatchFinished(
                request.id,
                operation,
                Box::new(result),
            ))
        });
    }

    pub(super) fn read_pending_decisions(&mut self, context: &ComponentContext<Self>) {
        let ids: Vec<_> = self.inbox.batches.keys().cloned().collect();
        for id in ids {
            self.send_decision_batch(&id, BatchOperation::Read, context);
        }
    }

    fn finish_decision_batch(
        &mut self,
        id: &str,
        operation: BatchOperation,
        result: MutationResult<OwnerBulkDecideResponse>,
        context: &ComponentContext<Self>,
    ) {
        let Some(batch) = self.inbox.batches.get_mut(id) else {
            return;
        };
        let again = batch.read.finish();
        let followup = !matches!(operation, BatchOperation::Submit);
        for decision in &batch.request.decisions {
            if !batch.waiting(decision) {
                continue;
            }
            let previous = batch.outcomes.remove(&decision.id);
            let outcome = DecisionReceipt::read(decision, &result, followup, previous);
            batch.outcomes.insert(decision.id.clone(), outcome);
            if !batch.waiting(decision) {
                self.inbox.selected.remove(&format!(
                    "{}@{}",
                    cursor(&decision.item),
                    decision.item.revision
                ));
            }
        }
        if !batch.pending() {
            if batch.task.is_some() {
                self.inbox.last_task = self.inbox.batches.remove(id);
            } else {
                self.inbox.last_bulk = self.inbox.batches.remove(id);
            }
        } else if again {
            self.send_decision_batch(id, BatchOperation::Read, context);
        }
        if !matches!(operation, BatchOperation::Read) || result.is_ok() {
            if self.main == Main::Inbox {
                self.refresh_inbox_page(context);
            }
            self.read_inbox_counts(context);
            if self.main == Main::Task {
                self.read_task_detail(context);
            }
        }
    }

    fn prepare_bulk(&mut self, choice: &str, context: &ComponentContext<Self>) {
        let inbox = &self.inbox;
        if inbox.error.is_some() {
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
        for item in inbox.items().iter().filter(|item| {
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
            .items()
            .iter()
            .filter(|item| inbox.filter.is_none_or(|kind| item.kind == kind))
            .collect();
        if selecting {
            items.push(KeyedView::new("bulk", self.inbox_bulk_bar(&shown, context)));
        }
        if let Some(result) = inbox.decision_summary(None) {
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
                    !inbox.page_read.busy(),
                    context.message(Message::Inbox(InboxMsg::Refresh)),
                ),
            ));
        }
        // A refused choice whose item the inbox no longer lists (a stale
        // choice): the daemon's words stay until the next decision.
        if let Some((at, text)) = inbox
            .refusal
            .as_ref()
            .filter(|(at, _)| !inbox.items().iter().any(|item| selection_key(item) == *at))
        {
            items.push(KeyedView::new(
                format!("refusal:{at}"),
                page_ui::read_failed(
                    format!("This item changed. {text}"),
                    "Read again",
                    !inbox.page_read.busy(),
                    context.message(Message::Inbox(InboxMsg::Refresh)),
                ),
            ));
        }
        if inbox.page.is_none() && inbox.error.is_none() {
            items.push(KeyedView::new(
                "reading",
                page_ui::quiet("Reading the inbox…"),
            ));
        } else if inbox.page.is_some() && shown.is_empty() {
            items.push(KeyedView::new(
                "empty",
                page_ui::quiet(if inbox.next().is_some() {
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
        if inbox.after.is_some() {
            items.push(KeyedView::new(
                "first",
                controls::text_button()
                    .on_click(context.message(Message::Inbox(InboxMsg::Refresh)))
                    .content(controls::label("First page")),
            ));
        }
        if inbox.next().is_some() {
            items.push(KeyedView::new(
                "more",
                controls::text_button()
                    .is_enabled(!inbox.page_read.busy())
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
        let busy = inbox.error.is_some();
        let approve = selected > 0
            && shown
                .iter()
                .filter(|item| inbox.selected.contains(&selection_key(item)))
                .all(|item| task_approval(item).is_some());
        controls::card_frame()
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
                        controls::text(format!("{selected} selected"), tokens::page::HEADING)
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
                (OwnerInboxKind::Hold, "clear_hold", _) => (
                    "I verified the fix — clear hold".to_owned(),
                    decide(choice, "Clear hold"),
                ),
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
            let enabled = !busy
                && !self.decision_waiting(&reference, choice)
                && (explained || !open_reason(choice));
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
                    if busy
                        || self.decision_waiting(&reference, choice)
                        || (open_reason(choice) && !explained)
                    {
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
                controls::secondary(
                    item.detail
                        .as_ref()
                        .map_or_else(|| reason.clone(), |detail| format!("{reason}\n{detail}")),
                )
                .text_wrapping(TextWrapping::Wrap)
                .is_text_selection_enabled(true),
            ),
        ];
        text.push(KeyedView::new(
            "id",
            controls::secondary(item.subject.clone())
                .text_trimming(TextTrimming::CharacterEllipsis)
                .is_text_selection_enabled(true)
                .automation_name(format!("ID {}", item.subject)),
        ));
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
        let batch_outcome = inbox.item_outcome(item);
        let visible_outcome = if item.kind == OwnerInboxKind::HarnessAuth {
            inbox.auth_outcomes.get(&auth_task)
        } else {
            inbox.outcomes.get(&reason_key).or(batch_outcome.as_ref())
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

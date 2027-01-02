//! Needs you: what only the owner can decide, one item per cause with a plain
//! sentence and one button that solves it. The items and their choices come
//! from `owner.inbox`; every decision is one `owner.decide` bound to the
//! revision shown. The Task page makes its decisions here too.

use std::collections::BTreeMap;

use super::*;
use eliot_core::api::{
    OwnerAction, OwnerDecideRequest, OwnerDecideResponse, OwnerInboxItem, OwnerInboxItemRef,
    OwnerInboxKind as Kind, OwnerInboxRequest, OwnerInboxResponse, ProfileCommandIssue,
};

const REASON: &str = "Decided by the owner in the window";

impl From<InboxMsg> for Message {
    fn from(msg: InboxMsg) -> Self {
        Self::Inbox(msg)
    }
}

#[derive(Clone, Debug)]
pub(super) enum InboxMsg {
    /// Owner counts and executable diagnostics from the sidebar's status read.
    Status(Fallible<eliot_core::api::DaemonSidebarResponse>),
    /// The items, and the names of the works whose folders they are about.
    Loaded(Fallible<(OwnerInboxResponse, crate::worktrees::Names)>),
    /// Make a choice for every item of one cause; a choice that needs the
    /// owner's words or a second look opens the dialog first.
    Choose(Vec<OwnerInboxItemRef>, OwnerAction),
    /// The dialog's text, its button and Cancel, bound to the dialog shown.
    Input(u64, String),
    Apply(u64),
    Close(u64),
    /// One outcome per displayed item.
    Decided(Vec<(String, Option<String>)>),
    OpenAgent(String),
}

/// A choice waiting for the owner's words.
struct Draft {
    items: Vec<OwnerInboxItemRef>,
    action: OwnerAction,
    /// The argument to fill in; without one the dialog only asks again.
    field: Option<String>,
    text: String,
}

#[derive(Default)]
pub(super) struct InboxState {
    /// Visible items by kind (`daemon.sidebar`).
    pub(super) counts: BTreeMap<Kind, usize>,
    pub(super) profile_command_issues: Vec<ProfileCommandIssue>,
    items: Option<Vec<OwnerInboxItem>>,
    names: crate::worktrees::Names,
    error: Option<String>,
    page_read: feed::Refresh,
    sidebar_read: feed::Refresh,
    deciding: HashSet<String>,
    /// Why the last decision on an item failed.
    failed: HashMap<String, String>,
    draft: Option<Draft>,
}

impl InboxState {
    pub(super) fn asking(&self) -> bool {
        self.draft.is_some()
    }

    pub(super) fn busy(&self, item: &OwnerInboxItemRef) -> bool {
        self.deciding.contains(&item.to_string())
    }

    pub(super) fn failure(&self, item: &OwnerInboxItemRef) -> Option<&str> {
        self.failed.get(&item.to_string()).map(String::as_str)
    }
}

fn reference(item: &OwnerInboxItem) -> OwnerInboxItemRef {
    OwnerInboxItemRef {
        kind: item.kind,
        subject: item.subject.clone(),
        revision: item.revision.clone(),
    }
}

/// A choice in the words of its button.
pub(super) fn choice_words(choice: &str) -> String {
    match choice {
        "pause_task" | "stop" => "Stop",
        "resume_task" => "Continue",
        "cancel" | "cancel_task" => "Discard",
        "edit_task_goal" => "Change the goal",
        "approve_removal" => "Remove the files",
        "keep" | "keep_workspace" => "Keep the files",
        "reconcile" | "verify_commit" => "Check again",
        "sign_in_provider" | "sign_in" => "Sign in",
        "resume" | "clear_hold" => "Try again",
        "release_checkout" => "Free the folder",
        "snooze" => "Not now",
        choice if choice.starts_with("approve") => "Approve",
        choice if choice.starts_with("reject") => "Ask for changes",
        choice => {
            let words = choice.replace(['_', '.'], " ");
            let mut chars = words.chars();
            return chars.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(chars).collect()
            });
        }
    }
    .to_owned()
}

/// The Agent an item is about, from its subject (`a12`, `waiting:a4:g1`).
fn subject_agent(subject: &str) -> Option<&str> {
    subject.split(':').find(|part| {
        part.strip_prefix('a').is_some_and(|digits| {
            !digits.is_empty() && digits.chars().all(|ch| ch.is_ascii_digit())
        })
    })
}

/// The argument the owner has to write. A reason only for the record is not
/// asked for.
fn asks_words(action: &OwnerAction) -> Option<String> {
    action
        .args
        .as_object()?
        .iter()
        .find(|(key, value)| value.is_null() && matches!(key.as_str(), "goal" | "reject"))
        .map(|(key, _)| key.clone())
}

/// An item about the folder of a work, not about the work.
fn about_folder(item: &OwnerInboxItem) -> bool {
    item.kind == Kind::CleanupWorktrees || item.subject.starts_with("worktree-removal:")
}

fn snooze() -> OwnerAction {
    OwnerAction {
        choice: "snooze".to_owned(),
        method: String::new(),
        args: serde_json::Value::Null,
        confirmation: None,
    }
}

/// One thing the owner can do: what happened in a sentence and the button
/// that solves it or leads to it.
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
    /// The other choices, with their words.
    menu: Vec<(String, Message)>,
    /// What Swarm knows about it, in its own words.
    details: String,
    failure: Option<String>,
    /// Each folder of a card about several, with its own choices.
    folders: Vec<Need>,
}

/// The Task an item is about.
fn item_task(item: &OwnerInboxItem) -> Option<String> {
    if item.kind != Kind::TaskWait {
        return None;
    }
    let ulid = |part: &&str| part.len() == 26 && part.bytes().all(|b| b.is_ascii_alphanumeric());
    item.recommended
        .iter()
        .chain(&item.choices)
        .find_map(|action| action.args.get("task_id")?.as_str().map(str::to_owned))
        .or_else(|| item.subject.split(':').find(ulid).map(str::to_owned))
}

/// When a model's limit ends, for a Task that waits for it.
fn limit_ends(item: &OwnerInboxItem, now: i64) -> Option<String> {
    let at = item.wait.as_ref()?.next_at_ms.filter(|at| *at > now)?;
    (item.kind == Kind::TaskWait && item.reason == "provider").then(|| {
        format!(
            "The models for this task have used up their limits. It goes on by itself when one is free again, at the latest {}.",
            usage_ui::clock(at, now)
        )
    })
}

/// What the agent of a Task asks for, in its own words: the daemon puts them
/// after its own first line.
fn asked(item: &OwnerInboxItem) -> Option<String> {
    let (_, words) = item.wait.as_ref()?.next_step.split_once("\n\n")?;
    (item.reason == "blocked:input")
        .then(|| words.strip_prefix("Blocked: ").unwrap_or(words).to_owned())
}

/// What happened, in one sentence, by the choice that solves it.
fn sentence(item: &OwnerInboxItem, choice: &str) -> &'static str {
    match (item.kind, choice) {
        (_, "sign_in" | "sign_in_provider") => {
            "You are signed out. Sign in so that its agents can work again."
        }
        (_, "resume_task") => "This task was stopped. Continue starts it from where it was.",
        (Kind::TaskWait, "clear_hold") => {
            "The models for this task have used up their limits. It goes on by itself when one is free again."
        }
        (_, "edit_task_goal") => "The task cannot go on as it is written. Change what you ask for.",
        (_, "keep" | "keep_workspace") => {
            "The work is over and its files are still there. Decide whether to keep them."
        }
        (_, "approve_removal") => {
            "The work is over and its files are saved in Git. The copy on this computer can go."
        }
        (_, "approve_gate")
            if item.reason.contains("merge") || item.reason.contains("integration") =>
        {
            "The work is written and reviewed. Approve merges it into main."
        }
        (_, choice) if choice.starts_with("approve") => {
            "The task waits for your approval. After it, the work goes on by itself."
        }
        (Kind::Hold, _) if item.reason == "auth" => {
            "You were signed out. Sign in there again, then let its agents go on."
        }
        (Kind::Hold, _) => {
            "The maker refused to work. When the cause is fixed, let its agents try again."
        }
        (Kind::Agent, _) => "The agent stopped with an error. Try again continues the chat.",
        (Kind::Stuck, _) => {
            "Cleaning up after finished work did not end. Check again finishes it; no work is lost."
        }
        _ => "The last step ended without a clear result. This finds out and goes on.",
    }
}

impl DesktopApp {
    /// The owner has to sign in to this agent app.
    pub(super) fn signed_out(&self, harness: &str) -> bool {
        let items = &mut self.inbox.items.iter().flatten();
        items.any(|item| {
            item.kind == Kind::HarnessAuth && item.subject == harness && !item.choices.is_empty()
        })
    }

    /// What waits for the owner, the longest first.
    pub(super) fn needs(&self) -> Vec<Need> {
        let mut needs: Vec<Need> = Vec::new();
        let mut causes: HashMap<String, Vec<&OwnerInboxItem>> = HashMap::new();
        for item in self.inbox.items.iter().flatten() {
            // One cause, one item: a Task once, the same reason of a kind once.
            let cause = match (item_task(item), subject_agent(&item.subject)) {
                (Some(task), _) => task,
                (None, Some(agent)) if item.kind != Kind::Stuck && !about_folder(item) => {
                    format!("{}:{agent}", item.kind.as_str())
                }
                _ if matches!(item.kind, Kind::HarnessAuth | Kind::HarnessCheck) => item.cursor(),
                _ => format!("{}:{}", item.kind.as_str(), item.reason),
            };
            causes.entry(cause).or_default().push(item);
        }
        for items in causes.values() {
            needs.extend(self.need(items));
        }
        needs.sort_by(|a, b| (b.age_ms, &a.key).cmp(&(a.age_ms, &b.key)));
        needs
    }

    /// The work whose folder this item is about.
    fn folder_work(&self, item: &OwnerInboxItem) -> Option<&str> {
        let agent = subject_agent(&item.subject)?;
        self.prefs
            .display_name(&format!("agent:{agent}"))
            .or_else(|| Some(self.inbox.names.get(agent)?.0.as_str()))
    }

    /// "Newest: “A”, “B”.": the works whose folders these items are about.
    fn folder_works(&self, items: &[&OwnerInboxItem]) -> Option<String> {
        let mut items = items.to_vec();
        items.sort_by_key(|item| item.age_ms);
        let mut names: Vec<&str> = Vec::new();
        for name in items.iter().filter_map(|item| self.folder_work(item)) {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        names.truncate(3);
        let newest = if items.len() > 1 { "Newest" } else { "Work" };
        (!names.is_empty()).then(|| format!("{newest}: “{}”.", names.join("”, “")))
    }

    fn need(&self, items: &[&OwnerInboxItem]) -> Option<Need> {
        let does = |action: &&OwnerAction| {
            // Discard throws work away: it is offered under "…" only.
            !["inspect", "review", "reject", "pause", "cancel"]
                .iter()
                .any(|word| action.choice.starts_with(word))
        };
        // The item of this cause that the owner can act on, an approval first.
        let main = |item: &&OwnerInboxItem| {
            let mut actions = item.recommended.iter().chain(&item.choices).filter(does);
            let first = actions.next().cloned();
            actions
                .find(|action| action.choice.starts_with("approve"))
                .cloned()
                .or(first)
        };
        let item = *items
            .iter()
            .max_by_key(|item| main(item).map(|action| action.choice.starts_with("approve")))?;
        let task = item_task(item);
        let folder = about_folder(item);
        // Folders are decided one by one, inside of their card.
        let several = folder && items.len() > 1;
        let agent = subject_agent(&item.subject).filter(|_| !several);
        let work = match (&task, agent) {
            (Some(task), _) => Message::Shell(ShellMsg::Task(task_ui::TaskMsg::Open(task.clone()))),
            (None, Some(agent)) => InboxMsg::OpenAgent(agent.to_owned()).into(),
            (None, None) => Message::Shell(ShellMsg::PlaceOpened(page_ui::Place::Inbox)),
        };
        let open = if folder {
            Message::Shell(ShellMsg::SettingsPage(settings_ui::Page::Worktrees))
        } else {
            work.clone()
        };
        let action = main(&item);
        // Kinds that are solved where the work is shown.
        let place = match item.kind {
            Kind::HarnessRequest => Some((
                "Answer",
                "The agent asks you something and waits for your answer.",
                open.clone(),
            )),
            Kind::WorkNotInGit | Kind::CleanupWorktrees => Some((
                "Open folders",
                "Agents left changes that are not saved in Git. Save what you need; the rest can be removed.",
                Message::Shell(ShellMsg::SettingsPage(settings_ui::Page::Worktrees)),
            )),
            Kind::TriggerWait if item.subject == "trigger:task.repair" => Some((
                "Not now",
                "Stopped tasks are not repaired by themselves at the moment. Look at the ones listed here.",
                InboxMsg::Choose(vec![reference(item)], snooze()).into(),
            )),
            Kind::TaskWait if item.reason == "gate:accept_review" => Some((
                "Read it",
                "The result is ready. Read it, then approve it or ask for changes.",
                open.clone(),
            )),
            Kind::TaskWait if item.reason == "review_independent_route" => Some((
                "Choose a model",
                "The work is done, but no model is left to review it. Add one under Review.",
                Message::Shell(ShellMsg::SettingsPage(settings_ui::Page::Routing)),
            )),
            Kind::TriggerWait => Some((
                "Open automations",
                "An automation is switched off after an error.",
                Message::Shell(ShellMsg::PlaceOpened(page_ui::Place::Automations)),
            )),
            Kind::Stuck if folder => Some((
                "Open folders",
                "The work is over, but Swarm could not remove its folder. Press Review there to try again; what is saved in Git stays.",
                open.clone(),
            )),
            _ => None,
        };
        let same: Vec<OwnerInboxItemRef> = items
            .iter()
            .filter(|other| {
                other.kind == item.kind
                    && (main(other).map(|a| a.choice) == action.as_ref().map(|a| a.choice.clone()))
            })
            .map(|item| reference(item))
            .collect();
        let (button, words, message) = match (place, &action) {
            (Some((button, words, message)), _) => (button.to_owned(), words, message),
            (None, Some(action)) => (
                choice_words(&action.choice),
                sentence(item, &action.choice),
                InboxMsg::Choose(same.clone(), action.clone()).into(),
            ),
            // Only the owner can repair it, outside of Swarm.
            (None, None) => {
                let wait = item.owner_wait();
                let words = wait
                    .map(|wait| wait.owner_action.as_ref().unwrap_or(&wait.next_step))
                    .or(item.detail.as_ref())
                    .map(String::as_str);
                let words = words.or_else(|| {
                    let mut choices = item.choices.iter();
                    choices
                        .any(|other| other.choice.starts_with("cancel"))
                        .then_some("This cannot go on by itself.")
                })?;
                let (button, message) = match (&task, agent) {
                    (Some(_), _) => ("Open the task".to_owned(), open.clone()),
                    (None, Some(_)) => ("Open the chat".to_owned(), open.clone()),
                    (None, None) => (
                        choice_words("snooze"),
                        InboxMsg::Choose(same.clone(), snooze()).into(),
                    ),
                };
                (button, words, message)
            }
        };
        let mut menu: Vec<(String, Message)> = Vec::new();
        if task.is_some() || agent.is_some() {
            let words = if task.is_some() {
                "Open the task"
            } else {
                "Open the chat"
            };
            if words != button {
                menu.push((words.to_owned(), work));
            }
        }
        if item.kind != Kind::HarnessRequest && !several {
            for other in &item.choices {
                let words = choice_words(&other.choice);
                if !["inspect", "review", "verify"]
                    .iter()
                    .any(|word| other.choice.starts_with(word))
                    && words != button
                    && !menu.iter().any(|(known, _)| *known == words)
                {
                    // Discard confirms one checkout, not every attempt of this Task.
                    let targets = if other.choice == "discard" {
                        vec![reference(item)]
                    } else {
                        same.clone()
                    };
                    menu.push((words, InboxMsg::Choose(targets, other.clone()).into()));
                }
            }
        }
        if !item.outcome_unknown && button != choice_words("snooze") {
            menu.push((
                choice_words("snooze"),
                InboxMsg::Choose(same.clone(), snooze()).into(),
            ));
        }
        let mut words = limit_ends(item, crate::handoff::now_ms())
            .or_else(|| asked(item))
            .unwrap_or_else(|| words.to_owned());
        if let Some(works) = self.folder_works(items).filter(|_| folder) {
            words = format!("{words} {works}");
        }
        let count = eliot_core::count_words(items.len() as u64, "folder", "folders");
        let title = match (&task, agent, item.kind) {
            (Some(task), ..) => self.task_title(task).unwrap_or("A task").to_owned(),
            (None, _, Kind::Stuck) if folder => format!("{count} could not be removed"),
            (None, None, Kind::Stuck) if item.subject.starts_with("disk-reserve:") => {
                "Low disk space".to_owned()
            }
            (None, None, Kind::Stuck) if item.subject.starts_with("store-writer:") => {
                "Swarm could not save its data".to_owned()
            }
            (None, _, Kind::CleanupWorktrees) => format!("Unsaved changes in {count}"),
            (None, Some(agent), _) => {
                let title = self.agent_title(agent);
                if title == agent {
                    "A chat".to_owned()
                } else {
                    title
                }
            }
            (None, None, Kind::HarnessAuth | Kind::HarnessCheck | Kind::Hold) => {
                // A hold of one route names its app only in the next step.
                let first = item.subject.split([':', '/']).next().unwrap_or_default();
                let step = item.wait.as_ref().map_or("", |wait| &wait.next_step);
                let harness = crate::picker::HARNESSES.into_iter().find(|harness| {
                    *harness == first || step.split([' ', '.']).any(|word| word == *harness)
                });
                harness
                    .map_or("A model", crate::picker::harness_label)
                    .to_owned()
            }
            (None, None, Kind::TriggerWait) if item.subject == "trigger:task.repair" => {
                "Automatic repair".to_owned()
            }
            (None, None, Kind::TriggerWait) => "Automation".to_owned(),
            _ => "Swarm".to_owned(),
        };
        let mut folders: Vec<Need> = Vec::new();
        for item in items.iter().filter(|_| several) {
            folders.extend(self.need(&[*item]).map(|need| Need {
                title: self.folder_work(item).unwrap_or("A chat").to_owned(),
                ..need
            }));
        }
        folders.sort_by_key(|need| need.age_ms);
        Some(Need {
            key: item.cursor(),
            title,
            sentence: words,
            age_ms: items.iter().map(|item| item.age_ms).max().unwrap_or(0),
            button,
            message,
            open,
            busy: same.iter().any(|item| self.inbox.busy(item)),
            menu,
            details: items
                .iter()
                .map(|item| item_details(item))
                .collect::<Vec<_>>()
                .join("\n\n"),
            failure: same
                .iter()
                .find_map(|item| self.inbox.failure(item))
                .map(str::to_owned),
            folders,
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
                    // A decision appeared or left: the open conversation's
                    // panel reads the inbox again.
                    if self.panel_counts() != before {
                        self.refresh_chat(context);
                    }
                    self.inbox.profile_command_issues = status.profile_command_issues;
                }
                if again {
                    self.read_inbox_counts(context);
                }
            }
            InboxMsg::Loaded(read) => {
                let inbox = &mut self.inbox;
                let again = inbox.page_read.finish();
                match read {
                    Ok((read, names)) => {
                        inbox.items = Some(read.items);
                        inbox.names.extend(names);
                        inbox.error = None;
                    }
                    Err(error) => inbox.error = Some(error),
                }
                if again {
                    self.read_inbox(context);
                }
            }
            InboxMsg::Choose(items, action) => {
                let field = asks_words(&action);
                if field.is_some() || action.confirmation.is_some() {
                    let text = field
                        .as_deref()
                        .filter(|field| *field == "goal")
                        .and_then(|_| self.task_goal(action.args["task_id"].as_str()?))
                        .unwrap_or_default();
                    self.inbox.draft = Some(Draft {
                        items,
                        action,
                        field,
                        text,
                    });
                } else {
                    self.decide(items, &action, None, context);
                }
            }
            InboxMsg::Input(epoch, text) => {
                if epoch == self.dialog.epoch
                    && let Some(draft) = &mut self.inbox.draft
                {
                    draft.text = text;
                }
            }
            InboxMsg::Apply(epoch) => {
                if epoch == self.dialog.epoch
                    && let Some(draft) = self.inbox.draft.take()
                {
                    let words = draft.field.map(|field| (field, draft.text));
                    self.decide(draft.items, &draft.action, words, context);
                }
            }
            InboxMsg::Close(epoch) => {
                if epoch == self.dialog.epoch {
                    self.inbox.draft = None;
                }
            }
            InboxMsg::Decided(results) => {
                for (item, error) in results {
                    self.inbox.deciding.remove(&item);
                    if let Some(message) = error {
                        self.inbox.failed.insert(item, message);
                    }
                }
                self.refresh_owner_views(true, context);
            }
            InboxMsg::OpenAgent(agent) => {
                self.open_agent(&agent, context);
            }
        }
    }

    fn decide(
        &mut self,
        items: Vec<OwnerInboxItemRef>,
        action: &OwnerAction,
        words: Option<(String, String)>,
        context: &ComponentContext<Self>,
    ) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let args = if let Some((field, text)) = words {
            Some(serde_json::json!({ field: text }))
        } else if action
            .args
            .get("reason")
            .is_some_and(serde_json::Value::is_null)
        {
            Some(serde_json::json!({ "reason": REASON }))
        } else {
            None
        };
        let mut requests = Vec::new();
        for item in items {
            let shown = item.to_string();
            if !self.inbox.deciding.insert(shown.clone()) {
                continue;
            }
            self.inbox.failed.remove(&shown);
            if self.main == Main::Task {
                // The button goes with the decision.
                self.take_focus(FocusTarget::Page);
            }
            let choice = if self.inbox.items.iter().flatten().any(|row| {
                row.matches(&item)
                    && row
                        .recommended
                        .as_ref()
                        .is_some_and(|a| a.choice == action.choice)
            }) {
                "recommended"
            } else {
                &action.choice
            };
            requests.push(OwnerDecideRequest::for_item(item, choice, args.clone()));
        }
        let _task = context.spawn_background(move |_| {
            client::block_on(async {
                let mut results = Vec::new();
                for request in requests {
                    let result =
                        eliot_client::client_call_typed(&data_dir, "owner.decide", &request)
                            .await
                            .and_then(OwnerDecideResponse::outcome);
                    results.push((
                        request.item.to_string(),
                        result.err().map(|e| e.user_message()),
                    ));
                }
                InboxMsg::Decided(results).into()
            })
        });
    }

    pub(super) fn read_inbox(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        if !self.inbox.page_read.begin() {
            return;
        }
        let known: HashSet<String> = self.inbox.names.keys().cloned().collect();
        self.spawn_read(context, move || {
            let request = OwnerInboxRequest {
                after: None,
                limit: Some(OwnerInboxRequest::MAX_ROWS),
            };
            let read = client::block_on(async {
                let read: OwnerInboxResponse =
                    client::read(&data_dir, "owner.inbox", &request).await?;
                let folders = read.items.iter().filter(|item| about_folder(item));
                let wanted: HashSet<String> = folders
                    .filter_map(|item| subject_agent(&item.subject))
                    .filter(|agent| !known.contains(*agent))
                    .map(str::to_owned)
                    .collect();
                let names = config_client::work_names(&data_dir, &wanted).await;
                Ok::<_, eliot_core::Error>((read, names))
            });
            ShellMsg::Inbox(InboxMsg::Loaded(read.map_err(|error| error.user_message())))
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

    pub(super) fn needs_view(&self, context: &mut ViewContext<Self>) -> View {
        let mut items = vec![KeyedView::new("title", page_ui::title("Needs you"))];
        if let Some(error) = &self.inbox.error {
            items.push(KeyedView::new(
                "error",
                InfoBar::new()
                    .is_open(true)
                    .is_closable(false)
                    .severity(InfoBarSeverity::Error)
                    .title("This list is not up to date")
                    .message(error),
            ));
        } else if self.inbox.items.is_none() {
            items.push(KeyedView::new(
                "reading",
                ProgressBar::new().is_indeterminate(true),
            ));
        }
        let needs = self.needs();
        if needs.is_empty() && self.inbox.items.is_some() {
            items.push(KeyedView::new(
                "empty",
                page_ui::quiet("Nothing waits for you. Agents go on by themselves."),
            ));
        }
        let cards: Vec<KeyedView> = needs
            .into_iter()
            .map(|need| KeyedView::new(need.key.clone(), need_card(need, context)))
            .collect();
        items.push(KeyedView::new(
            "needs",
            StackPanel::new()
                .spacing(tokens::spacing::XS)
                .keyed_children(cards),
        ));
        page_ui::page("Needs you", tokens::layout::READING_WIDTH, items)
    }

    /// The dialog for a choice that needs the owner's words or a second look.
    pub(super) fn decision_dialog(&self, context: &mut ViewContext<Self>) -> Option<ContentDialog> {
        let draft = self.inbox.draft.as_ref()?;
        let epoch = self.dialog.epoch;
        let title = choice_words(&draft.action.choice);
        let note = match (draft.field.as_deref(), draft.action.choice.as_str()) {
            (Some("goal"), _) => "The agent goes on with the new goal.",
            (Some(_), _) => "Say what should be different. The agent reads it and tries again.",
            (None, "cancel_task") => {
                "The agent stops and the task ends. Its work so far stays in Git and is not merged."
            }
            (None, "approve_removal") => {
                "The files of this finished task are removed from this computer. The work stays in Git."
            }
            (None, _) => draft.action.confirmation.as_deref().unwrap_or_default(),
        };
        let input = draft.field.as_ref().map(|field| {
            controls::field()
                .element_ref(&self.dialog.field)
                .automation_name(if field == "goal" {
                    "Goal"
                } else {
                    "What to change"
                })
                .accepts_return(true)
                .text_wrapping(TextWrapping::Wrap)
                .min_height(tokens::layout::GOAL_TEXT_MIN_HEIGHT)
                .max_height(tokens::layout::GOAL_TEXT_MAX_HEIGHT)
                .text(draft.text.clone())
                .on_text_changed(crate::views::text_edits(
                    context.callback(move |text| InboxMsg::Input(epoch, text).into()),
                ))
                .into()
        });
        let note = controls::body(note)
            .text_wrapping(TextWrapping::Wrap)
            .into();
        Some(dialog_ui::surface(
            context,
            epoch,
            title.clone(),
            StackPanel::new()
                .spacing(tokens::spacing::MD)
                .keyed_children(crate::views::slots([Some(note), input]))
                .into(),
            dialog_ui::actions(
                Button::new()
                    .element_ref(&self.dialog.close)
                    .on_click(context.message(InboxMsg::Close(epoch).into()))
                    .content("Cancel")
                    .into(),
                View::from(
                    Button::new()
                        .style(ButtonStyle::Accent)
                        .element_ref(&self.dialog.primary)
                        .is_enabled(draft.field.is_none() || !draft.text.trim().is_empty())
                        .on_click(context.message(InboxMsg::Apply(epoch).into()))
                        .content(title),
                ),
            ),
            tokens::layout::GOAL_DIALOG_WIDTH,
        ))
    }
}

/// Everything Swarm knows about an item, for whoever repairs it.
fn item_details(item: &OwnerInboxItem) -> String {
    let wait = item.owner_wait();
    let affected = item
        .group
        .as_ref()
        .filter(|group| group.affected > 1)
        .map(|group| format!("Affects {} items.", group.affected));
    [
        item.detail.clone(),
        wait.map(|wait| wait.next_step.clone()),
        wait.and_then(|wait| wait.owner_action.clone()),
        item.instructions.clone(),
        affected,
        Some(format!("{} · {}", item.reason, item.subject)),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join("\n")
}

/// One item as a native Expander: what happened and its buttons in the
/// header, the technical words inside.
fn need_card(need: Need, context: &mut ViewContext<DesktopApp>) -> View {
    let mut text = vec![
        KeyedView::new(
            "title",
            controls::text(need.title.clone(), tokens::text::EMPHASIZED)
                .text_trimming(TextTrimming::CharacterEllipsis)
                .tooltip(need.title.clone()),
        ),
        KeyedView::new("sentence", now_ui::need_sentence(&need.sentence)),
        KeyedView::new(
            "age",
            controls::secondary(format!("Waits {}", monitor::elapsed_label(need.age_ms))),
        ),
    ];
    if let Some(failure) = need.failure {
        text.push(KeyedView::new("failure", page_ui::error_line(failure)));
    }
    let mut buttons = vec![KeyedView::new(
        "do",
        Button::new()
            .style(ButtonStyle::Accent)
            .is_enabled(!need.busy)
            .automation_name(format!("{}: {}", need.button, need.title))
            .on_click(context.message(need.message))
            .content(need.button),
    )];
    if !need.menu.is_empty() {
        buttons.push(KeyedView::new(
            "menu",
            more_button(&need.title, need.menu, !need.busy, context),
        ));
    }
    let content: View = if need.folders.is_empty() {
        details(need.details).into()
    } else {
        let rows = need.folders.into_iter();
        StackPanel::new()
            .keyed_children(
                rows.map(|folder| KeyedView::new(folder.key.clone(), folder_row(folder, context)))
                    .collect::<Vec<_>>(),
            )
            .into()
    };
    Expander::new()
        .horizontal_alignment(HorizontalAlignment::Stretch)
        .horizontal_content_alignment(HorizontalAlignment::Stretch)
        .automation_name(need.title)
        .header(now_ui::row(controls::glyph::ATTENTION, text, buttons))
        .content(content)
        .into()
}

fn details(words: String) -> TextBlock {
    controls::secondary(words)
        .text_wrapping(TextWrapping::Wrap)
        .is_text_selection_enabled(true)
}

/// One folder of a card: its work, where it is and its own choices.
fn folder_row(need: Need, context: &mut ViewContext<DesktopApp>) -> Grid {
    let mut text = vec![
        KeyedView::new(
            "title",
            controls::body(need.title.clone()).text_wrapping(TextWrapping::Wrap),
        ),
        KeyedView::new("details", details(need.details)),
    ];
    if let Some(failure) = need.failure {
        text.push(KeyedView::new("failure", page_ui::error_line(failure)));
    }
    let menu = more_button(&need.title, need.menu, !need.busy, context);
    now_ui::row(
        controls::glyph::FOLDER,
        text,
        vec![KeyedView::new("menu", menu)],
    )
}

/// The "…" button with the choices that are not the main one.
pub(super) fn more_button(
    about: &str,
    entries: Vec<(String, Message)>,
    enabled: bool,
    context: &mut ViewContext<DesktopApp>,
) -> View {
    let items: Vec<MenuItem> = entries
        .iter()
        .map(|(words, _)| MenuItem::item(words.clone(), words.clone()))
        .collect();
    controls::icon_button()
        .is_enabled(enabled)
        .automation_name(format!("More: {about}"))
        .content(controls::icon(controls::glyph::MORE))
        .menu(Menu::new(
            items,
            crate::views::menu_keys(context.callback(move |key: String| {
                entries.iter().find(|(words, _)| *words == key).map_or(
                    Message::Shell(ShellMsg::Now(now_ui::NowMsg::Nothing)),
                    |(_, message)| message.clone(),
                )
            })),
        ))
}

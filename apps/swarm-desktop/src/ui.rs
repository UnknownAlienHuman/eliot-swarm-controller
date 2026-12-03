//! Desktop screen: one native WinUI 3 window through Reactor.
//!
//! Donor: `windows-reactor` 0.100.0 (Microsoft windows-rs,
//! https://github.com/microsoft/windows-rs), MIT OR Apache-2.0, rust-version
//! 1.95. Used as a direct dependency; no donor source is copied.
//!
//! Data path: every read and mutation runs on a Reactor background worker
//! and calls [`crate::client`] / [`crate::feed`], which use the existing
//! typed daemon RPC and its validators. The UI thread never performs RPC.
//! Each control binds its Agent, generation and turn/request at click time
//! (see [`crate::state::BoundAction`]); later selection changes cannot
//! retarget an in-flight submission. Results carry the selection epoch and
//! are dropped when the conversation they were read for is no longer shown.
//!
//! Reactor integration (windows-rs default branch; `Cargo.lock` records the
//! commit), gaps stated rather than papered over: the transcript
//! `ScrollView` is anchored at its end (`vertical_anchor_ratio`), so reading
//! further up keeps the position, and opening a conversation or sending
//! scrolls it to the end through its `ElementRef` (`request_scroll_to`).
//! A "N new" jump button is not built (k98). Code blocks are monospace
//! (`TextBlock::font_family`). There is no clipboard (see
//! [`crate::clipboard`]), no IME composition event and no key events on
//! `TextBox`: Enter sends through the window's thread keyboard hook, which
//! marks the line break that Enter without Shift typed into the composer
//! ([`crate::shortcuts::take_plain_enter`]); Shift+Enter keeps it.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use eliot_core::Command;
use eliot_core::ErrorCode;
use eliot_core::api::{
    AgentGetResponse, AgentListOrder, AgentListRequest, CommandSubmitResponse, ProfileListResponse,
    ProfileSummary, ReparentResponse, RuleListEntry, ScriptListResponse, ScriptReadResponse,
    ScriptSaveResponse,
};
use windows_reactor::*;

use crate::views::{Column, MaybeContent};

mod assignment_ui;
mod automation_ui;
mod bulk_ui;
mod chat_ui;
mod configure_ui;
mod dialog_ui;
mod diff_ui;
mod goal_ui;
mod handoff_ui;
mod inbox_ui;
mod launch_ui;
mod link_ui;
mod menu_ui;
mod monitor_ui;
mod move_ui;
pub(crate) mod page_ui;
mod pane_ui;
mod picker_ui;
mod profiles_ui;
mod project_ui;
mod reveal;
mod scripts_ui;
mod settings_ui;
mod shell_ui;
mod sidebar_ui;
mod split_ui;
mod task_ui;
mod usage_ui;
pub(crate) use crate::tokens;

use automation_ui::AutomationMsg;
use bulk_ui::BulkMsg;
use chat_ui::ChatMsg;
use configure_ui::ConfigureMsg;
use launch_ui::LaunchMsg;
use menu_ui::MenuMsg;
use monitor_ui::MonitorMsg;
use move_ui::MoveMsg;
use profiles_ui::ProfilesMsg;
use project_ui::ProjectMsg;
use scripts_ui::ScriptsMsg;
use settings_ui::{Page, SettingsMsg};
use shell_ui::{Main, Panel, ShellMsg};

use crate::chat::{Conversation, Invalidation};
use crate::client::{self, LaunchTarget};
use crate::config_client;
use crate::config_view::{self, ProfilesActions, ProfilesData, RuleNamespace};
use crate::configure;
use crate::controls;
use crate::feed::{self, Delivery, Depth, Reread, Snapshot};
use crate::live::{self, LiveStatus, Next};
use crate::markdown::Doc;
use crate::monitor::{self, Monitor, MonitorSnapshot};
use crate::monitor_view;
use crate::nav::{self, UiAgent};
use crate::profiles;
use crate::reparent;
use crate::scripts;
use crate::state::{BoundAction, Drafts, MutationLedger, Selection};
use crate::views::{self, RenderCache, RenderedItem, RowCallbacks};

/// Agent rows per `agent.list` page in the navigation list.
const AGENT_PAGE: usize = 100;
/// Harnesses an Owner ad-hoc launch accepts (the daemon validates again).
const ADHOC_HARNESSES: [&str; 5] = ["codex", "claude", "muse", "opencode", "antigravity"];
/// Where a project's Git data shows while `project.list` marks it
/// `git_refreshing`.
const GIT_REFRESHING: &str = "Refreshing Git metadata…";
/// Why an action that needs current checkouts waits meanwhile.
const GIT_PAUSED: &str = "Paused while Git metadata refreshes";

/// UI copy of one project registration. Its name is derived, never the
/// registration ID ([`DesktopApp::place_title`]).
#[derive(Clone, Debug)]
struct UiProject {
    id: String,
    profiles: Vec<String>,
    workspace: String,
    /// The Git common directory registered with the checkout: its
    /// repository, which the sidebar groups by.
    common_dir: String,
    /// The repository's name from its `origin` remote (`project.list`);
    /// while `git_refreshing`, the last one read (display only).
    origin: Option<String>,
    /// The verified checkouts; while `git_refreshing`, the last ones read,
    /// whose existence is unknown ([`nav::Checkout::paused`]).
    git_checkouts: Vec<eliot_core::api::ProjectCheckoutView>,
    /// Git monitoring has no current observation (`project.list`'s
    /// `git_refreshing`): the Git data above is the last known.
    git_refreshing: bool,
    /// The registered folder is gone.
    missing: bool,
    /// Launch policy use in the last 24 hours (`project.list`).
    policy_usage: eliot_core::api::ProjectPolicyUsageView,
}

/// One page of the navigation list with its honest counters.
#[derive(Clone, Debug)]
struct AgentPage {
    rows: Vec<UiAgent>,
    next: Option<String>,
    total: usize,
    /// The archived Agents the default list leaves out (first page only).
    archived: nav::Archived,
    /// Every lifecycle state's total in the page's scope, when the request
    /// named states (`state_totals`).
    totals: Option<Vec<eliot_core::api::AgentStateTotal>>,
}

/// UI copy of one pending request with its exact control binding.
#[derive(Clone, Debug)]
struct UiPending {
    binding: BoundAction,
    kind: String,
    summary: String,
    questions: Vec<eliot_core::requests::Question>,
    /// An approval's offered choices (Approve once, Approve always, Deny).
    choices: Vec<eliot_core::requests::ApprovalChoice>,
}

/// Readback for the selected Agent.
#[derive(Clone, Debug)]
struct UiDetail {
    /// The Agent this readback is of: every control checks it against the
    /// open Agent before binding to the generation and turn below.
    agent: String,
    generation: i64,
    active_turn: Option<String>,
    pending: Vec<UiPending>,
    harness: String,
    settings: configure::Settings,
    state: eliot_core::AgentState,
    /// Observe-only Agents reject native control verbs.
    observe_only: bool,
    /// Retained project identity and optional distinct authorization scope.
    project: String,
    project_scope: Option<String>,
    parent: Option<String>,
    /// Actual task checkout, which can differ from its project on a worktree.
    workspace: Option<String>,
    project_instructions: Option<Vec<String>>,
    /// The routing decision recorded at admission (None: an explicit
    /// profile or harness).
    routing: Option<eliot_core::RoutingDecision>,
    /// The latest Owner stop or interrupt the daemon retained as refused.
    control_failure: Option<eliot_core::api::AgentControlFailure>,
    /// The task's Git branch.
    branch: Option<String>,
    /// The branch or commit the task's worktree was made from (`base_ref`).
    base_ref: Option<String>,
    /// The frozen hierarchy root: the task this Agent works under (itself
    /// for a task).
    root: String,
    /// When the Agent was created (ms since the epoch).
    created_at: i64,
    /// The hold on the Agent's frozen account or profile, if any.
    provider_hold: Option<eliot_core::api::AgentProviderHold>,
    /// The session's context fill, when the harness reports the tokens
    /// used.
    context: Option<ContextFill>,
    /// With no Eliot Goal installed, the first linked input as the Goal
    /// objective (`default_goal_objective`, automation.md "Default Goal
    /// objective"): the header and the Goal dialog show it.
    default_goal_objective: Option<String>,
}

/// Admission of one draft submission (Send, Steer or Resume): bound Agent,
/// draft revision and submitted text.
#[derive(Clone, Debug)]
struct SendOutcome {
    what: &'static str,
    agent: String,
    command_id: String,
    /// A resume's linked `<id>/send`, when it carried text.
    linked: Option<String>,
    draft_rev: u64,
    text: String,
    state: String,
    recovered: bool,
}

/// Admission of one launch-with-text: the new Agent and its linked input,
/// with the choice that was actually submitted (the picker stays editable
/// while the launch is in flight, so completion never reads it again).
#[derive(Clone, Debug)]
struct LaunchOutcome {
    agent: String,
    generation: i64,
    command_id: String,
    linked_command: Option<String>,
    text: String,
    /// The Owner's Goal fields the launch carried (`args.goal`).
    goal: Option<client::LaunchGoal>,
    launch_rev: u64,
    submitted: Submitted,
}

/// What one launch submitted: the picker choice (harness, model, effort),
/// its access level and where it runs.
#[derive(Clone, Debug, PartialEq)]
struct Submitted {
    choice: crate::picker::Choice,
    /// The harness that starts: the chosen model's, or the preset's.
    harness: Option<String>,
    access: crate::settings::Access,
    chat: bool,
    workspace: String,
    /// The explicitly chosen registered project's ID ("" for chats and
    /// for every other folder): the pending Agent row carries the project
    /// ID or none, never the workspace path. The desktop never
    /// re-implements the daemon's project resolution, so any other folder
    /// stays unknown until the daemon Agent row arrives.
    project: String,
}

type Fallible<T> = Result<T, String>;
type MutationResult<T> = Result<T, eliot_core::Error>;
/// One rule namespace read: its rules and whether more remain.
type RulePage = (Vec<RuleListEntry>, bool);

/// A control the desktop moves keyboard focus to on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FocusTarget {
    Composer,
    Search,
}

/// Messages are plain owned data so background workers can return them.
#[derive(Clone, Debug)]
enum Message {
    DialogFocus(u64, u8),
    DialogFocusFallback(u64, u8),
    DialogClosed(u64),
    Shell(ShellMsg),
    Launch(LaunchMsg),
    Chat(ChatMsg),
    Configure(ConfigureMsg),
    Monitor(MonitorMsg),
    Inbox(inbox_ui::InboxMsg),
    Profiles(ProfilesMsg),
    Project(ProjectMsg),
    Automation(AutomationMsg),
    Scripts(ScriptsMsg),
    Handoff(handoff_ui::HandoffMsg),
    Settings(SettingsMsg),
    Menu(MenuMsg),
    Move(MoveMsg),
    Bulk(BulkMsg),
    /// The Goal dialog.
    Goal(goal_ui::GoalMsg),
    /// The right pane: its tabs, width, Changes, Agents and Terminal.
    Pane(pane_ui::PaneMsg),
    /// Open a path in File Explorer (any path row's click).
    Reveal(String, String),
}

/// The input to the single desktop window: the workspace, the saved window
/// placement its first frame opens with, and the size note that remembers
/// the last observed window size for the one `[desktop]` write after the
/// window closes.
#[derive(Clone)]
struct DesktopInput {
    /// `--workspace`, when given.
    workspace: Option<PathBuf>,
    /// `[desktop] window`, read before the window exists.
    window: Option<crate::settings::WindowPlacement>,
    /// The outer bounds `window` opens at ([`crate::window_place::initial_bounds`]).
    bounds: Option<windows_reactor::WindowPlacement>,
    /// `[desktop] panels`, read with `window`.
    panels: Option<crate::settings::Panels>,
    close_note: CloseNote,
}

impl PartialEq for DesktopInput {
    fn eq(&self, other: &Self) -> bool {
        self.workspace == other.workspace
    }
}

/// The data directory the one `[desktop]` write after the window closes
/// goes to: the window names it once it is known. The size and place come
/// from the closing window's placement ([`crate::window_place`]). Shared
/// with [`run`], which outlives the component.
#[derive(Clone, Default)]
struct CloseNote(Arc<Mutex<Option<PathBuf>>>);

impl PartialEq for CloseNote {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl CloseNote {
    fn set_data_dir(&self, data_dir: PathBuf) {
        if let Ok(mut note) = self.0.lock() {
            *note = Some(data_dir);
        }
    }

    fn data_dir(&self) -> Option<PathBuf> {
        self.0.lock().ok().and_then(|note| note.clone())
    }
}

struct DesktopApp {
    /// The checkout named by `--workspace`; it is registered through
    /// `project.discover` at start. Without the flag nothing is registered
    /// (the launch folder never becomes a project implicitly).
    opened_workspace: Option<PathBuf>,
    data_dir: Fallible<PathBuf>,
    /// The latest status, shown in the details panel.
    status: String,
    /// A notice for the owner above the composer, until dismissed.
    alert: Option<String>,
    dialog: dialog_ui::Focus,
    /// The `[desktop]` preferences (theme, what opens at start).
    prefs: crate::settings::Preferences,
    /// A preferences write is running (see `save_preferences`).
    prefs_saving: bool,
    /// Counts local preference choices; a read issued before the latest
    /// choice does not overwrite it.
    prefs_rev: u64,
    /// The startup conversation was considered (once per window).
    startup_done: bool,
    /// Keyboard focus held back until the window is the foreground window
    /// (see `take_focus`).
    focus_held: Option<FocusTarget>,
    /// The saved window size the first frame declares (constant: a later
    /// declaration would resize the window after it is shown).
    preferred_window: Option<(u32, u32)>,
    /// The saved outer bounds Reactor restores before the first show
    /// (constant; Reactor reads only the first declaration).
    initial_bounds: Option<windows_reactor::WindowPlacement>,
    /// Where the window's close write goes (see [`CloseNote`]).
    close_note: CloseNote,
    /// The size class and docking result the size observer last posted.
    layout: split_ui::Layout,
    /// `[desktop]` was read.
    preferences_loaded: bool,
    /// False for the one render after the screen tree is re-created: the
    /// multi-line editors are then created empty (see `reprime_fields`).
    fields_primed: bool,
    /// Tags one re-prime; a `FieldsPrimed` for an older one is ignored.
    prime_epoch: u64,
    /// Renders composed so far, and the count when the last re-prime began:
    /// the editors get their text only after a render without it.
    renders: std::cell::Cell<u64>,
    prime_after: u64,
    ledger: MutationLedger,
    /// Ledger key of the single unresolved submission; blocks duplicates.
    in_flight_key: Option<String>,
    main: Main,
    panel: Panel,
    settings_page: Page,
    configure: configure_ui::ConfigureState,
    /// Catalogue read ids handed out by `read_catalog`: each read's
    /// reply carries the id of the read that started it, so a reply
    /// for an earlier read never clears or fills a later one (#681).
    /// Unlike `ConfigureState`, this survives opening another
    /// conversation.
    catalog_seq: u64,
    editor: profiles_ui::ProfilesEditor,
    /// The unified settings: the read sections, the page's drafts and
    /// each section's last save result.
    settings: settings_ui::SettingsState,
    /// The daemon could not start in the selected private data directory.
    startup_error: Option<eliot_core::Error>,
    /// The daemon link after the first connection: a probe, or a restart
    /// of a daemon that stopped answering.
    link: link_ui::LinkState,
    scripts: scripts_ui::ScriptsEditor,
    handoff: handoff_ui::DialogState,
    nav: shell_ui::ShellState,
    launch: launch_ui::LaunchState,
    chat: chat_ui::ChatState,
    monitor: monitor_ui::MonitorState,
    /// The Owner inbox: its items and the navigation's counts.
    inbox: inbox_ui::InboxState,
    /// The Usage popover's holds and when the limits were read.
    usage: usage_ui::UsageState,
    automation: automation_ui::AutomationState,
    /// The open project page and its reads.
    project: project_ui::ProjectState,
    task: task_ui::TaskState,
    /// The project page's manager assignment, transfer and note (§12.2, §12.3).
    assignment: assignment_ui::AssignState,
    /// The sidebar's right-click menu, rename and confirmation.
    menu: menu_ui::MenuState,
    /// The right pane's width, its tabs' reads and choices.
    pane: pane_ui::PaneState,
    /// The open bulk action (remove projects, archive or delete tasks).
    bulk: Option<bulk_ui::BulkDialog>,
    /// The open Goal dialog.
    goal: goal_ui::GoalState,
    /// Dialog epochs handed out by [`Self::start_bulk`]: each dialog's
    /// replies carry the epoch of the dialog that started them (#682).
    bulk_seq: u64,
    missing_cleanup: HashMap<String, bulk_ui::MissingCleanup>,
    /// The path whose last open in Explorer failed, and why (shown under
    /// that path's row).
    revealed: Option<(String, String)>,
}

impl DesktopApp {
    fn submitting(&self) -> bool {
        self.in_flight_key.is_some()
    }

    fn set_status(&mut self, status: impl Into<String>) {
        self.status = status.into();
    }

    /// End the in-flight submission. A definite admission also releases the
    /// ledger entry; an uncertain outcome keeps the entry, so the next click
    /// of the same action reuses the same mutation id.
    fn settle_mutation(&mut self, admitted: bool) {
        if let Some(key) = self.in_flight_key.take()
            && admitted
        {
            self.ledger.complete(&key);
        }
    }
}

/// Load daemon-verified project identities and check whether a registration is missing.
fn load_projects_blocking(data_dir: &Path) -> Fallible<Vec<UiProject>> {
    client::block_on(async {
        Ok(config_client::list_projects(data_dir)
            .await
            .map_err(|error| error.to_string())?
            .into_iter()
            .map(|registration| UiProject {
                missing: folder_missing(&nav::display_path(&registration.checkout)),
                workspace: registration.checkout,
                common_dir: registration.repo_common_dir,
                profiles: registration.profiles,
                origin: registration.origin,
                id: registration.id,
                git_checkouts: registration.checkouts,
                git_refreshing: registration.git_refreshing,
                policy_usage: registration.policy_usage,
            })
            .collect())
    })
}

/// A project read over the shown projects: a refreshing row carries no Git
/// data, so it keeps the origin and checkouts last read for the same
/// registration (display only) until its marker clears.
fn keep_last_known(fresh: &mut [UiProject], shown: &[UiProject]) {
    for project in fresh.iter_mut().filter(|project| project.git_refreshing) {
        if let Some(last) = shown.iter().find(|last| {
            last.id == project.id
                && last.workspace == project.workspace
                && last.common_dir == project.common_dir
        }) {
            project.origin.clone_from(&last.origin);
            project.git_checkouts.clone_from(&last.git_checkouts);
        }
    }
}

/// The sidebar's grouping readback on a worker: every `chat.organization`
/// group with its header and exact totals in one bounded server read (no
/// per-project polling), plus the `organization.changed` rows committed
/// after `changes_after`, so loaded rows refresh by id. Every poll reads
/// it: an assignment or transfer decision moves no list watermark. Only
/// the grouping fields are set; a failed read sets `stale` and its error
/// lines, and the caller keeps the last server grouping (nothing is
/// synthesized) and the cursor. Queue state is polled independently
/// ([`load_queue_blocking`]).
fn load_organization_blocking(
    data_dir: &Path,
    archived: eliot_core::api::ArchivedFilter,
    changes_after: Option<i64>,
) -> nav::Organization {
    client::block_on(async {
        let changes = match changes_after {
            Some(after) => Some(client::organization_changes(data_dir, after).await),
            None => None,
        };
        let groups = client::chat_organization(data_dir, archived).await;
        match (groups, changes) {
            (Ok((groups, watermark)), None) => nav::Organization {
                groups,
                changes_after: Some(watermark),
                ..nav::Organization::default()
            },
            (Ok((groups, _)), Some(Ok((changes, next)))) => nav::Organization {
                groups,
                changes_after: Some(next),
                changes,
                ..nav::Organization::default()
            },
            // The cursor fell below the retained changes (a delete prunes
            // its rows' history): the grouping just read is whole, so the
            // cursor restarts at its watermark instead of asking again for
            // a history that is gone; the caller reads the rest whole.
            (Ok((groups, watermark)), Some(Err(error))) if error.code == ErrorCode::HistoryGap => {
                nav::Organization {
                    groups,
                    changes_after: Some(watermark),
                    history_gap: true,
                    ..nav::Organization::default()
                }
            }
            (groups, changes) => {
                let mut errors = Vec::new();
                if let Err(error) = &groups {
                    errors.push(format!("Projects not read: {}", error.user_message()));
                }
                if let Some(Err(error)) = &changes {
                    errors.push(format!(
                        "Project changes not read: {}",
                        error.user_message()
                    ));
                }
                errors.push("Project list stale: showing the last server grouping.".to_owned());
                nav::Organization {
                    stale: true,
                    errors,
                    changes_after,
                    ..nav::Organization::default()
                }
            }
        }
    })
}

/// One queue-state read: the `launch.queue` waits (`None` when the read
/// failed), the watched intents read back, the watched intents the daemon
/// does not know, and the error lines.
#[derive(Clone, Debug)]
pub(super) struct QueueRead {
    pub(super) queue: Option<eliot_core::api::LaunchQueueView>,
    pub(super) intents: Vec<eliot_core::api::LaunchIntentView>,
    pub(super) missing: Vec<String>,
    pub(super) errors: Vec<String>,
}

/// The sidebar's queue state on a worker, polled independently of the
/// grouping read: every `launch.queue` page and this window's watched
/// intents (`launch.intent.get`), so an arbiter's decision reports without
/// waiting on the project read. A watched intent the daemon does not know
/// is reported missing; any other failed intent read keeps it watched and
/// the next read retries.
fn load_queue_blocking(data_dir: &Path, watched: Vec<String>) -> QueueRead {
    client::block_on(async {
        let mut read = QueueRead {
            queue: None,
            intents: Vec::new(),
            missing: Vec::new(),
            errors: Vec::new(),
        };
        match client::launch_queue(data_dir).await {
            Ok(queue) => read.queue = Some(queue),
            Err(error) => read
                .errors
                .push(format!("Launch queue not read: {}", error.user_message())),
        }
        for id in watched {
            match client::launch_intent(data_dir, &id).await {
                Ok(intent) => read.intents.push(intent),
                Err(error) if error.code == ErrorCode::NotFound => read.missing.push(id),
                Err(_) => {}
            }
        }
        read
    })
}

/// Whether a folder is provably gone (an unreadable one is not "missing").
fn folder_missing(folder: &str) -> bool {
    matches!(
        std::fs::symlink_metadata(folder),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    )
}

fn project_checkouts(projects: &[UiProject]) -> Vec<nav::Checkout> {
    let mut rows = Vec::new();
    let mut keys = HashSet::new();
    for project in projects {
        let common = nav::path_key(&project.common_dir);
        for git in &project.git_checkouts {
            if keys.insert((common.clone(), nav::path_key(&git.path))) {
                rows.push(nav::Checkout {
                    path: git.path.clone(),
                    registration_ids: Vec::new(),
                    common_dir: project.common_dir.clone(),
                    branch: git.branch.clone(),
                    main: Some(git.main),
                    origin: project.origin.clone(),
                    missing: false,
                    refreshing: project.git_refreshing,
                });
            }
        }
    }
    for project in projects {
        if keys.insert((
            nav::path_key(&project.common_dir),
            nav::path_key(&project.workspace),
        )) {
            let mut row = nav::Checkout::new(&project.workspace, &project.common_dir);
            row.origin = project.origin.clone();
            row.missing = project.missing;
            row.refreshing = project.git_refreshing;
            rows.push(row);
        }
    }
    for row in &mut rows {
        row.registration_ids = projects
            .iter()
            .filter(|project| {
                nav::path_key(&project.common_dir) == nav::path_key(&row.common_dir)
                    && nav::path_key(&project.workspace) == nav::path_key(&row.path)
            })
            .map(|project| project.id.clone())
            .collect();
    }
    rows
}

/// One validated page of Agent rows on a worker, with chat and archived flags.
fn load_agents_blocking(
    data_dir: &Path,
    request: &AgentListRequest,
    archived: Option<&str>,
) -> Fallible<AgentPage> {
    client::block_on(async {
        let (reply, flags) = client::list_agents_flagged(data_dir, request, archived)
            .await
            .map_err(|error| {
                if archived.is_some() {
                    client::archived_filter_error(&error)
                } else {
                    error.to_string()
                }
            })?;
        // The default list leaves archived Agents out; the fleet line still
        // counts the live ones (an archived chat may be idle, not stopped).
        // Only a full load of the history takes this second read: branch,
        // attention, search and refresh reads carry their own filters (the
        // refresh reads it only when its totals moved, see `refresh_head`).
        let archived = if archived.is_none()
            && request.after.is_none()
            && request.parent.is_none()
            && request.states.is_none()
            && request.query.is_none()
        {
            read_archived(data_dir, request.limit)
                .await
                .unwrap_or_default()
        } else {
            nav::Archived::default()
        };
        Ok(AgentPage {
            rows: reply
                .agents
                .iter()
                .map(|row| {
                    let mut agent = UiAgent::from_summary(&row.summary);
                    if let Some((chat, archived)) = flags.get(&agent.id) {
                        agent.chat = *chat;
                        agent.archived = *archived;
                    }
                    agent
                })
                .collect(),
            next: reply.next,
            total: reply.total,
            archived,
            totals: reply.state_totals,
        })
    })
}

/// The archived Agents the default list leaves out, counted over one
/// `agent.list {archived: only}` page and its total.
async fn read_archived(data_dir: &Path, limit: usize) -> Fallible<nav::Archived> {
    let only = AgentListRequest {
        limit,
        ..AgentListRequest::default()
    };
    let (page, _) = client::list_agents_flagged(data_dir, &only, Some("only"))
        .await
        .map_err(|error| error.to_string())?;
    let rows: Vec<UiAgent> = page
        .agents
        .iter()
        .map(|row| UiAgent::from_summary(&row.summary))
        .collect();
    Ok(nav::Archived::of(&rows, page.total))
}

/// One Agent by id, whatever page it is on: `agent.get` decides whether it
/// exists; a word search on its id supplies its listed title when it can.
fn read_agent_row(data_dir: &Path, id: &str) -> MutationResult<UiAgent> {
    let reply = client::block_on(client::get_agent(data_dir, id))?;
    let request = AgentListRequest {
        limit: AGENT_PAGE,
        order: AgentListOrder::Recent,
        query: Some(id.to_owned()),
        ..Default::default()
    };
    let listed = load_agents_blocking(data_dir, &request, Some("include"))
        .ok()
        .and_then(|page| page.rows.into_iter().find(|row| row.id == id));
    Ok(UiAgent::from_read(&reply.agent, listed))
}

fn detail_from(reply: &AgentGetResponse) -> UiDetail {
    let pending = reply
        .agent
        .pending
        .iter()
        .map(|request| UiPending {
            binding: BoundAction::request_control(
                &reply.agent.id,
                reply.agent.generation,
                &request.id,
            ),
            kind: request.kind.clone(),
            summary: request_summary(&request.details),
            questions: serde_json::from_value::<eliot_core::requests::QuestionRequest>(
                request.details.clone(),
            )
            .map(|request| request.questions)
            .unwrap_or_default(),
            choices: serde_json::from_value::<eliot_core::requests::ApprovalRequest>(
                request.details.clone(),
            )
            .map(|request| request.choices)
            .unwrap_or_default(),
        })
        .collect();
    UiDetail {
        agent: reply.agent.id.clone(),
        generation: reply.agent.generation,
        active_turn: reply.agent.active_turn.clone(),
        pending,
        harness: reply.agent.harness.clone(),
        settings: configure::Settings::from_reply(reply),
        state: reply.agent.state,
        observe_only: reply.agent.observe_only,
        project: reply.agent.project.clone(),
        project_scope: reply.agent.project_scope.clone(),
        parent: reply.agent.parent.clone(),
        workspace: reply.agent.workspace.clone(),
        project_instructions: crate::monitor_view::project_instruction_lines(reply),
        routing: reply.agent.profile_choice.clone(),
        control_failure: reply.last_control_failure.clone(),
        branch: reply.agent.branch.clone(),
        base_ref: reply.agent.base_ref.clone(),
        root: reply.agent.root.clone(),
        created_at: reply.agent.created_at,
        provider_hold: reply.provider_hold.clone(),
        context: reply.session_usage.as_ref().and_then(|usage| {
            let fill = ContextFill {
                used: usage.context_used_tokens.filter(|used| *used >= 0),
                window: usage.context_window_tokens.filter(|window| *window > 0),
                observed_at: usage.observed_at,
            };
            (fill.used.is_some() || fill.window.is_some()).then_some(fill)
        }),
        default_goal_objective: reply.default_goal_objective.clone(),
    }
}

/// A session's context as its harness reports it (`session_usage`, brand
/// book §9.5): the tokens in the context and the window, each when the
/// harness reports it (a share needs both), and when it was observed.
#[derive(Clone, Debug, PartialEq)]
struct ContextFill {
    used: Option<i64>,
    window: Option<i64>,
    observed_at: Option<i64>,
}

impl ContextFill {
    /// The share of the window in use, when both are known.
    fn percent(&self) -> Option<f64> {
        let (used, window) = (self.used?, self.window?);
        Some((used as f64 / window as f64 * 100.0).clamp(0.0, 100.0))
    }
}

fn request_summary(details: &serde_json::Value) -> String {
    details
        .get("summary")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("The Agent needs your answer.")
        .to_owned()
}

/// Wait (bounded, cancellable) until one retained command is terminal. The
/// wait is server-side `swarm.wait` in short slices, so a closed window stops
/// it within about a second. The outcome stays the daemon's; this only reads it.
fn settle_command(
    data_dir: &Path,
    id: &str,
    max_seconds: u64,
    cancelled: &dyn Fn() -> bool,
) -> Fallible<Command> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(max_seconds);
    loop {
        if let Some(command) = wait_slice(data_dir, id, deadline)? {
            return Ok(command);
        }
        if cancelled() {
            return Err(format!(
                "stopped waiting; command {id} continues in the daemon"
            ));
        }
        if tokio::time::Instant::now() >= deadline {
            let command = client::block_on(client::read_command(data_dir, id))
                .map_err(|error| error.to_string())?;
            return Err(format!(
                "command {id} still {} after {max_seconds}s; its outcome stays with the daemon",
                format!("{:?}", command.state).to_lowercase()
            ));
        }
    }
}

/// One server-side wait of at most [`SETTLE_SLICE`] for one command: its
/// terminal record, or `None` when the slice ends first.
fn wait_slice(
    data_dir: &Path,
    id: &str,
    deadline: tokio::time::Instant,
) -> Fallible<Option<Command>> {
    let slice = (tokio::time::Instant::now() + SETTLE_SLICE).min(deadline);
    client::block_on(client::wait_command(data_dir, id, slice)).map_err(|error| error.to_string())
}

/// Longest server-side wait per slice while a settle loop watches commands.
/// Bounds how long a closed window waits before the loop sees cancellation.
const SETTLE_SLICE: std::time::Duration = std::time::Duration::from_secs(1);

/// Follow a `timer.run` command to its Run child and wait (bounded,
/// cancellable) until that command is terminal. The timeout, custody and
/// unknown outcome are the daemon's; this only reads them.
fn settle_run(data_dir: &Path, parent: Command, cancelled: &dyn Fn() -> bool) -> Fallible<Command> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15 * 60);
    let mut watched = parent;
    loop {
        if cancelled() {
            return Err(
                "stopped waiting (window closed or cancelled); the Run continues in the daemon"
                    .to_owned(),
            );
        }
        // The parent-to-Run hop is a readback of its children, not a wait.
        if watched.verb != "run" {
            let children = client::block_on(client::command_children(data_dir, &watched.id))
                .map_err(|error| error.to_string())?;
            if let Some(run) = children.into_iter().find(|child| child.verb == "run") {
                watched = run;
                continue;
            }
        }
        // A refused or settled timer occurrence without a Run child ends here too.
        if scripts::is_terminal(watched.state) {
            return Ok(watched);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "still {} after 15 minutes; the outcome stays with the daemon (command {})",
                format!("{:?}", watched.state).to_lowercase(),
                watched.id
            ));
        }
        if let Some(settled) = wait_slice(data_dir, &watched.id, deadline)? {
            watched = settled;
        }
    }
}

impl DesktopApp {
    /// Programmatic keyboard focus (a no-op while the control is unbound).
    /// Focusing a control activates a window that is not active, so a
    /// desktop started without activation holds the request until its
    /// window is the foreground window (`window_place::may_take_focus`,
    /// `ShellMsg::FocusHeld`); the latest request wins.
    fn take_focus(&mut self, target: FocusTarget) {
        // An open dialog owns the keyboard (a conversation's history that
        // lands behind it must not pull focus out of its field); closing it
        // gives focus back ([`DesktopApp::sync_dialog`]).
        if self.dialog_kind() != 0 {
            return;
        }
        let hold = !crate::window_place::may_take_focus();
        crate::window_place::hold_focus(hold);
        if hold {
            self.focus_held = Some(target);
            return;
        }
        self.focus_held = None;
        let _ = match target {
            FocusTarget::Composer => self.chat.composer_ref.request_focus(),
            FocusTarget::Search => self.nav.search_ref.request_focus(),
        };
    }
}

fn submit_note(reply: &CommandSubmitResponse) -> String {
    format!("{:?}", reply.state).to_lowercase()
}

impl Component for DesktopApp {
    type Input = DesktopInput;
    type Message = Message;

    fn create(input: &DesktopInput, context: &ComponentContext<Self>) -> Self {
        let data_dir = client::data_dir().map_err(|error| error.to_string());
        let mut app = Self {
            opened_workspace: input.workspace.clone(),
            data_dir,
            status: "Connecting to the daemon…".to_owned(),
            alert: None,
            dialog: dialog_ui::Focus::default(),
            // The saved panel widths from the first frame, as the daemon's
            // read will report them.
            prefs: crate::settings::Preferences {
                panels: input.panels,
                ..crate::settings::Preferences::default()
            },
            prefs_saving: false,
            prefs_rev: 0,
            startup_done: false,
            focus_held: None,
            close_note: input.close_note.clone(),
            preferred_window: input.window.map(|window| (window.width, window.height)),
            initial_bounds: input.bounds,
            // The first frame's guess from the saved size and panel widths,
            // until the size observer posts.
            layout: {
                let widths = split_ui::PanelWidths::of(input.panels);
                split_ui::Layout::of(
                    input.window.map_or(tokens::layout::WINDOW_WIDTH, |window| {
                        f64::from(window.width)
                    }),
                    widths.sidebar,
                    false,
                    widths.pane,
                )
            },
            preferences_loaded: false,
            fields_primed: true,
            prime_epoch: 0,
            renders: std::cell::Cell::new(0),
            prime_after: 0,
            ledger: MutationLedger::default(),
            in_flight_key: None,
            main: Main::Conversation,
            panel: Panel::Closed,
            settings_page: Page::General,
            configure: configure_ui::ConfigureState::default(),
            catalog_seq: 0,
            editor: profiles_ui::ProfilesEditor::default(),
            settings: settings_ui::SettingsState::default(),
            startup_error: None,
            link: link_ui::LinkState::default(),
            scripts: scripts_ui::ScriptsEditor::default(),
            handoff: handoff_ui::DialogState::default(),
            nav: shell_ui::ShellState {
                selection: Selection::default(),
                projects: Vec::new(),
                organization: nav::Organization::default(),
                organization_loading: false,
                queue_loading: false,
                agents: Vec::new(),
                branches: HashMap::new(),
                expanded: HashSet::new(),
                tree_epoch: 0,
                agents_next: None,
                agents_total: 0,
                archived: nav::Archived::default(),
                agents_loading: false,
                paging: false,
                list_epoch: 0,
                list_totals: None,
                attention_due: false,
                archived_due: false,
                head_due: false,
                pending_select: None,
                collapsed: HashSet::new(),
                unfolded: HashSet::new(),
                show_archived: false,
                search: shell_ui::Search::default(),
                search_ref: ElementRef::new(),
                found: Default::default(),
                shortcuts: None,
                pace: live::Pace::default(),
                sidebar_collapsed: false,
                overlay_open: false,
                history: Default::default(),
                place_read: None,
                place_epoch: 0,
                batch: None,
                project_reads: 0,
                projects_failing: false,
            },
            launch: launch_ui::LaunchState {
                workspace: input
                    .workspace
                    .as_ref()
                    .map(|workspace| workspace.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                ..Default::default()
            },
            chat: chat_ui::ChatState {
                convo: None,
                detail: None,
                epoch: 0,
                depth: Depth::default(),
                live: LiveStatus::Idle,
                live_task: None,
                pace: live::Pace::default(),
                reread_inflight: false,
                invalidated: Invalidation::default(),
                docs: HashMap::new(),
                render_cache: RenderCache::default(),
                items: Rc::new(Vec::new()),
                expanded: HashSet::new(),
                composer_ref: ElementRef::new(),
                transcript_ref: ElementRef::new(),
                pending_local: None,
                waiting_label: None,
                inputs_checking: false,
                inputs_pace: live::Pace::default(),
                launches: HashMap::new(),
                opened_from_search: false,
                drafts: Rc::default(),
                pending_retry: HashMap::new(),
                steers_sent: crate::chat::SentSteers::default(),
                answers: HashMap::new(),
                confirm_force: None,
                control_failures: HashSet::new(),
                stopping: None,
                stopped: HashMap::new(),
                loss: None,
                goal: None,
                goal_reading: false,
                goal_again: false,
                goal_error: None,
                decisions: None,
                decisions_facts: None,
                decisions_reading: false,
                decisions_again: false,
                decisions_error: None,
                holds: None,
                hold_waited: None,
                decision_at: 0,
                decide_reason: String::new(),
                preview: Default::default(),
            },
            monitor: monitor_ui::MonitorState::default(),
            inbox: inbox_ui::InboxState::default(),
            usage: usage_ui::UsageState::default(),
            automation: automation_ui::AutomationState::default(),
            project: project_ui::ProjectState::default(),
            task: task_ui::TaskState::default(),
            assignment: assignment_ui::AssignState::default(),
            menu: menu_ui::MenuState::default(),
            pane: pane_ui::PaneState::default(),
            bulk: None,
            goal: goal_ui::GoalState::default(),
            bulk_seq: 0,
            missing_cleanup: HashMap::new(),
            revealed: None,
        };
        if let Err(error) = crate::elements::install() {
            app.status = error;
        }
        app.note_data_dir();
        if let Ok(data_dir) = app.data_dir.clone() {
            let _start = app.start_connection(data_dir, 0, context);
        }
        // On the UI thread, before its message loop runs.
        match crate::shortcuts::install() {
            Ok(chords) => {
                app.nav.shortcuts = Some(Arc::new(Mutex::new(chords)));
                app.watch_shortcuts(context);
            }
            Err(error) => app.status = error,
        }
        app
    }

    fn update(&mut self, message: Message, context: &ComponentContext<Self>) {
        let here = self.location();
        match message {
            Message::DialogClosed(epoch) => {
                if self.dialog.epoch == epoch {
                    self.dialog_key(crate::shortcuts::PopoverKey::Escape, context);
                }
            }
            Message::DialogFocusFallback(epoch, tries) => {
                self.focus_dialog_close(epoch, tries, context)
            }
            Message::DialogFocus(epoch, tries) => self.focus_dialog(epoch, tries, context),
            Message::Shell(msg) => self.shell_update(msg, context),
            Message::Launch(msg) => self.launch_update(msg, context),
            Message::Chat(msg) => self.chat_update(msg, context),
            Message::Configure(msg) => self.configure_update(msg, context),
            Message::Monitor(msg) => self.monitor_update(msg, context),
            Message::Inbox(msg) => self.inbox_update(msg, context),
            Message::Profiles(msg) => self.profiles_update(msg, context),
            Message::Project(msg) => self.project_update(msg, context),
            Message::Settings(msg) => self.settings_update(msg, context),
            Message::Automation(msg) => self.automation_update(msg, context),
            Message::Scripts(msg) => self.scripts_update(msg, context),
            Message::Handoff(msg) => self.handoff_update(msg, context),
            Message::Menu(msg) => self.menu_update(msg, context),
            Message::Move(msg) => self.move_update(msg, context),
            Message::Bulk(msg) => self.bulk_update(msg, context),
            Message::Goal(msg) => self.goal_update(msg, context),
            Message::Pane(msg) => self.pane_update(msg, context),
            Message::Reveal(item, path) => self.reveal_path(item, path),
        }
        // A place opened from the compact window's navigation pane closes it.
        if self.nav.overlay_open && self.location() != here {
            self.nav.overlay_open = false;
        }
        self.record_location();
        crate::vendor_sign_in::set_daemon_down(self.daemon_down());
        self.sync_monitor();
        self.sync_pane(context);
        self.sync_dialog(context);
        self.sync_preview(context);
    }

    fn view(&self, _input: &DesktopInput, context: &mut ViewContext<Self>) -> View {
        self.renders.set(self.renders.get() + 1);
        self.shell_view(context)
    }
}

/// Run the single desktop window. Blocks while the WinUI message loop runs;
/// closing the window disconnects the UI, never the Agent. The window opens
/// at the saved size, place and maximized state (`[desktop] window`, read
/// from the settings file before it exists); afterwards its last normal
/// size and place and its maximized state persist once into `[desktop]`,
/// only when they differ from the saved value.
pub fn run(workspace: Option<PathBuf>) -> Result<(), String> {
    let saved = client::data_dir()
        .ok()
        .map(|data_dir| crate::settings::saved_desktop(&data_dir))
        .unwrap_or_default();
    let window = saved.window;
    let close_note = CloseNote::default();
    // On this thread, which creates the window (Reactor runs WinUI here).
    let placement = crate::window_place::install(window);
    let result = App::run_component::<DesktopApp>(DesktopInput {
        workspace,
        window,
        bounds: crate::window_place::initial_bounds(
            window,
            (
                tokens::layout::WINDOW_WIDTH as u32,
                tokens::layout::WINDOW_HEIGHT as u32,
            ),
        ),
        panels: saved.panels,
        close_note: close_note.clone(),
    })
    .map_err(|error| error.to_string());
    let closed = match placement {
        Ok(hook) => hook.finish(),
        Err(error) => {
            crate::startup::note(&error);
            None
        }
    };
    // Without a read placement the saved place stays as it was, and so
    // does the saved size without a normal size in bounds.
    let size = closed
        .map(|closed| (closed.width, closed.height))
        .filter(|&(width, height)| {
            eliot_core::api::desktop_window_in_bounds(width, height, None, None)
        })
        .or(window.map(|saved| (saved.width, saved.height)));
    if let (Some(data_dir), Some((width, height))) = (close_note.data_dir(), size) {
        let placement = crate::settings::WindowPlacement {
            width,
            height,
            x: closed
                .map(|closed| closed.x)
                .or(window.and_then(|saved| saved.x)),
            y: closed
                .map(|closed| closed.y)
                .or(window.and_then(|saved| saved.y)),
            maximized: closed.map_or(window.is_some_and(|saved| saved.maximized), |closed| {
                closed.maximized
            }),
        };
        if let Err(error) =
            client::block_on(crate::settings::save_window_on_close(&data_dir, placement))
        {
            crate::startup::note(&format!("window placement not saved: {error}"));
        }
    }
    result
}

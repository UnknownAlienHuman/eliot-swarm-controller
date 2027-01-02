//! Desktop screen: one native WinUI 3 window through Reactor.
//!
//! Donor: `windows-reactor` 0.101.0 (Microsoft windows-rs,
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
//! [`crate::clipboard`]) and no IME composition event. The window's keys
//! arrive as `PreviewKeyDown` on its root ([`crate::shortcuts`]): Enter
//! sends by marking the line break that Enter without Shift typed into
//! the composer ([`crate::shortcuts::take_plain_enter`]); Shift+Enter
//! keeps it.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;

use eliot_core::Command;
use eliot_core::ErrorCode;
use eliot_core::api::{
    AgentGetRequest, AgentGetResponse, AgentListOrder, AgentListRequest, CommandSubmitResponse,
    ProfileListResponse, ProfileSummary, ReparentResponse, WindowRequest,
};
use windows_reactor::*;

use crate::views::{Column, MaybeContent};

mod assignment_ui;
mod automation_form;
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
mod now_ui;
pub(crate) mod page_ui;
mod pane_ui;
mod picker_ui;
mod profiles_ui;
mod project_ui;
mod reveal;
mod settings_ui;
mod shell_ui;
mod sidebar_ui;
mod split_ui;
mod task_ui;
mod triggers_ui;
mod usage_ui;
pub(crate) use crate::tokens;

use bulk_ui::BulkMsg;
use chat_ui::ChatMsg;
use configure_ui::ConfigureMsg;
use launch_ui::LaunchMsg;
use menu_ui::MenuMsg;
use monitor_ui::MonitorMsg;
use move_ui::MoveMsg;
use profiles_ui::ProfilesMsg;
use project_ui::ProjectMsg;
use settings_ui::{Page, SettingsMsg};
use shell_ui::{Main, Panel, ShellMsg};
use triggers_ui::TriggersMsg;

use crate::chat::{Conversation, Invalidation};
use crate::client::{self, LaunchTarget};
use crate::config_client;
use crate::config_view::{self, ProfilesActions, ProfilesData};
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
use crate::state::{BoundAction, Drafts, MutationLedger, Selection};
use crate::views::{self, RenderCache, RenderedItem, RowCallbacks};

/// Agent rows per `agent.list` page in the navigation list.
const AGENT_PAGE: usize = 100;
/// Harnesses an Owner ad-hoc launch accepts (the daemon validates again).
const ADHOC_HARNESSES: [&str; 6] = [
    "codex",
    "claude",
    "muse",
    "opencode",
    "antigravity",
    "grok-build",
];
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
    /// Its work goes to a forge: a real project, not a scratch copy.
    publishes: bool,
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
    /// Shared with the Details panel; controls bind to this exact readback.
    reply: Arc<AgentGetResponse>,
    pending: Vec<UiPending>,
    /// Configure can refresh these independently after an expired receipt.
    settings: configure::Settings,
}

impl UiDetail {
    fn agent(&self) -> &eliot_core::Agent {
        &self.reply.agent
    }

    fn context(&self) -> Option<ContextFill> {
        let usage = self.reply.session_usage.as_ref()?;
        let fill = ContextFill {
            used: usage.context_used_tokens.filter(|used| *used >= 0),
            window: usage.context_window_tokens.filter(|window| *window > 0),
            observed_at: usage.observed_at,
        };
        (fill.used.is_some() || fill.window.is_some()).then_some(fill)
    }

    fn turn_control(&self) -> Option<BoundAction> {
        let agent = self.agent();
        let turn = agent.active_turn.as_deref()?;
        (!agent.observe_only).then(|| BoundAction::turn_control(&agent.id, agent.generation, turn))
    }

    fn resumable(&self) -> bool {
        let agent = self.agent();
        matches!(
            agent.state,
            eliot_core::AgentState::Stopped
                | eliot_core::AgentState::Failed
                | eliot_core::AgentState::Lost
        ) && agent.active_turn.is_none()
            && !agent.observe_only
    }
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

fn request_sign_in(data_dir: &Path, harness: &str) -> Fallible<String> {
    use eliot_core::api::auth_login::{AuthLoginRequest, AuthLoginResponse};
    let name = crate::picker::harness_label(harness);
    client::block_on(eliot_client::client_call_typed(
        data_dir,
        "auth.login",
        &AuthLoginRequest {
            harness: harness.into(),
            revision: None,
        },
    ))
    .map(|reply: AuthLoginResponse| format!("{name} sign-in: {}.", reply.status.as_str()))
    .map_err(|error| format!("{name} sign-in was not confirmed: {}", error.user_message()))
}

/// A control the desktop moves keyboard focus to on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FocusTarget {
    /// The message box, or the question that stands in its place.
    Composer,
    /// The page: its first control is the next Tab stop.
    Page,
    /// The pane that covers the conversation.
    Pane,
}

/// Messages are plain owned data so background workers can return them.
#[derive(Clone, Debug)]
enum Message {
    RestartWindow,
    WindowRestarted(Fallible<()>),
    WindowChoice(ContentDialogResult),
    WindowReply(Result<Vec<String>, String>),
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
    Triggers(TriggersMsg),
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
    RevealFinished(u64, Option<String>, Fallible<()>),
}

/// Workspace and saved window layout for the first frame.
#[derive(Clone)]
struct DesktopInput {
    report_open: bool,
    /// `--workspace`, when given.
    workspace: Option<PathBuf>,
    /// `[desktop] window`, read before the window exists.
    window: Option<crate::settings::WindowPlacement>,
    /// The outer bounds `window` opens at ([`crate::window_place::initial_bounds`]).
    bounds: Option<windows_reactor::WindowPlacement>,
    /// `[desktop] panels`, read with `window`.
    panels: Option<crate::settings::Panels>,
}

impl PartialEq for DesktopInput {
    fn eq(&self, other: &Self) -> bool {
        self.workspace == other.workspace
    }
}

struct DesktopApp {
    report_open: bool,
    image: Fallible<crate::startup::Image>,
    update: Fallible<crate::startup::Update>,
    restart_error: Option<String>,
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
    closing: Option<Result<Vec<String>, String>>,
    close_busy: bool,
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
    /// Keyboard focus to move once this update is done.
    focus_wanted: Option<FocusTarget>,
    /// The place, the pane, whether it covered the conversation and whether
    /// a question stood in the message box's place, as the last update left
    /// them.
    focus_seen: (Option<shell_ui::Location>, bool, bool, bool),
    /// The main area is collapsed under the pane that covers it.
    main_collapsed: bool,
    /// The navigation led to this place, or the person is in the search:
    /// the keyboard stays there.
    keeps_keyboard: bool,
    page_ref: ElementRef<Border>,
    decision_ref: ElementRef<Border>,
    pane_ref: ElementRef<Button>,
    /// The saved window size the first frame declares (constant: a later
    /// declaration would resize the window after it is shown).
    preferred_window: Option<(u32, u32)>,
    /// The saved outer bounds Reactor restores before the first show
    /// (constant; Reactor reads only the first declaration).
    initial_bounds: Option<windows_reactor::WindowPlacement>,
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
    handoff: handoff_ui::DialogState,
    nav: shell_ui::ShellState,
    launch: launch_ui::LaunchState,
    chat: chat_ui::ChatState,
    monitor: monitor_ui::MonitorState,
    /// Now and Finished: the Tasks read.
    now: now_ui::NowState,
    /// The Owner inbox: its items and the navigation's counts.
    inbox: inbox_ui::InboxState,
    /// The Usage popover's holds and when the limits were read.
    usage: usage_ui::UsageState,
    triggers: triggers_ui::TriggersState,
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
    /// The path whose last open in Explorer failed, and why (shown under
    /// that path's row).
    revealed: Option<(String, String)>,
    reveal_epoch: u64,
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
                publishes: registration.git.is_some(),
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

/// The fleet cursor covers placement changes. This snapshot supplies the
/// current manager, transfer and totals, including changes without events.
fn load_organization_blocking(
    data_dir: &Path,
    archived: eliot_core::api::ArchivedFilter,
) -> nav::Organization {
    match client::block_on(client::chat_organization(data_dir, archived)) {
        Ok(groups) => nav::Organization {
            groups,
            ..Default::default()
        },
        Err(error) => nav::Organization {
            stale: true,
            errors: vec![
                format!("Projects not read: {}", error.user_message()),
                "Project list stale: showing the last server grouping.".to_owned(),
            ],
            ..Default::default()
        },
    }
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
/// intents (`launch.intent.get`), so the launch outcome reports without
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
            let request = eliot_core::api::LaunchIntentGetRequest { id: id.clone() };
            let intent = async {
                request.validate()?;
                let reply: eliot_core::api::LaunchIntentView =
                    eliot_client::client_call_typed(data_dir, "launch.intent.get", &request)
                        .await?;
                if reply.id != request.id {
                    return Err(client::invalid_reply(
                        "launch.intent.get",
                        "it names another intent",
                    ));
                }
                Ok(reply)
            }
            .await;
            match intent {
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
        let mut request = request.clone();
        request.archived = match archived {
            Some("only") => eliot_core::api::ArchivedFilter::Only,
            Some("include") => eliot_core::api::ArchivedFilter::Include,
            _ => eliot_core::api::ArchivedFilter::Exclude,
        };
        let reply = client::call(data_dir, &request).await.map_err(|error| {
            if archived.is_some() {
                error.user_message()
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
                .map(|row| UiAgent::from_summary(&row.summary))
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
        archived: eliot_core::api::ArchivedFilter::Only,
        limit,
        ..AgentListRequest::default()
    };
    let page = client::call(data_dir, &only)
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
    let reply = client::block_on(client::call(data_dir, &AgentGetRequest::new(id)))?;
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

fn detail_from(reply: &Arc<AgentGetResponse>) -> UiDetail {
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
            questions: eliot_core::api::discovery::decode_reply_payload::<
                eliot_core::requests::QuestionRequest,
            >(&mut request.details.clone())
            .map(|request| request.questions)
            .unwrap_or_default(),
            choices: eliot_core::api::discovery::decode_reply_payload::<
                eliot_core::requests::ApprovalRequest,
            >(&mut request.details.clone())
            .map(|request| request.choices)
            .unwrap_or_default(),
        })
        .collect();
    UiDetail {
        reply: Arc::clone(reply),
        pending,
        settings: configure::Settings::from_reply(reply),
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

/// Observe the original daemon command without changing its execution.
fn settle_command(
    data_dir: &Path,
    id: &str,
    max_seconds: u64,
    cancelled: &dyn Fn() -> bool,
) -> Fallible<Command> {
    use eliot_client::CommandWaitObservation;
    use tokio::time::Instant;

    let deadline = Instant::now() + std::time::Duration::from_secs(max_seconds);
    let mut wait = eliot_client::CommandWait::new(id).map_err(|error| error.to_string())?;
    let observation = |wait: &eliot_client::CommandWait| match wait.last() {
        Some(CommandWaitObservation::Exact(state)) => state.as_str().to_owned(),
        Some(CommandWaitObservation::Snapshot(state)) => {
            format!("wait snapshot: {state}; exact settlement unconfirmed")
        }
        None => "no confirmed observation".to_owned(),
    };
    loop {
        if cancelled() {
            return Err(format!(
                "stopped waiting; command {id} continues in the daemon (last observation: {})",
                observation(&wait),
            ));
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(format!(
                "command {id} unsettled after {max_seconds}s (last observation: {}); its outcome stays with the daemon",
                observation(&wait),
            ));
        }
        let slice = (now + SETTLE_SLICE).min(deadline);
        match client::block_on(eliot_client::wait_command(data_dir, &mut wait, slice)) {
            Ok(Some(command)) => return Ok(command),
            Ok(None) => {}
            Err(error) => {
                return Err(format!(
                    "command {id} readback unavailable: {error} (last observation: {})",
                    observation(&wait),
                ));
            }
        }
    }
}

/// Bound the yielding IPC read as well as the server's requested wait.
const SETTLE_SLICE: std::time::Duration = std::time::Duration::from_secs(1);

impl DesktopApp {
    /// Programmatic keyboard focus, once this update is done. Focusing a
    /// control activates a window that is not active, so a desktop started
    /// without activation holds the request until its
    /// window is the foreground window (`window_place::may_take_focus`,
    /// `ShellMsg::FocusHeld`); the latest request wins.
    fn take_focus(&mut self, target: FocusTarget) {
        // An open dialog owns the keyboard (a conversation's history that
        // lands behind it must not pull focus out of its field); closing it
        // gives focus back ([`DesktopApp::sync_dialog`]).
        if self.dialog_kind() == 0 {
            self.focus_wanted = Some(target);
        }
    }

    /// A new place takes the keyboard, unless the navigation led there; so
    /// does a pane that covers the conversation; a pane closed or docked and
    /// a settled question that still had it give it back to the message box.
    /// Another conversation opens in sight: a pane that would cover it closes.
    fn sync_focus(&mut self, context: &ComponentContext<Self>) {
        let place = self.location();
        if place != self.focus_seen.0 && self.pane_covers() {
            self.pane.full = false;
            self.close_panel();
        }
        let covers = self.pane_covers();
        if covers != self.main_collapsed && crate::elements::set_shown(split_ui::MAIN_ID, !covers) {
            self.main_collapsed = covers;
        }
        let asks = !self.decisions().is_empty();
        let seen = (place, self.panel_shown(), covers, asks);
        let was = std::mem::replace(&mut self.focus_seen, seen);
        let now = &self.focus_seen;
        let chosen = std::mem::take(&mut self.keeps_keyboard);
        let talk = self.main == Main::Conversation;
        if now.0 != was.0 {
            if !chosen {
                self.take_focus(if talk {
                    FocusTarget::Composer
                } else {
                    FocusTarget::Page
                });
            }
        } else if now.2 && !was.2 {
            self.take_focus(FocusTarget::Pane);
        } else if talk
            && !now.2
            && (was.2
                || !now.1 && was.1
                || !now.3 && was.3 && crate::elements::has_focus(chat_ui::QUESTION_ID))
        {
            self.take_focus(FocusTarget::Composer);
        }
        let Some(target) = self.focus_wanted.take() else {
            return;
        };
        let hold = !crate::window_place::may_take_focus();
        crate::window_place::hold_focus(hold);
        self.focus_held = hold.then_some(target);
        if !hold {
            self.focus_now(target, shell_ui::FOCUS_TRIES, context);
        }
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
            report_open: input.report_open,
            image: crate::startup::Image::running(),
            update: Ok(crate::startup::Update::Current),
            restart_error: None,
            opened_workspace: input.workspace.clone(),
            data_dir,
            status: "Connecting to the daemon…".to_owned(),
            alert: None,
            dialog: dialog_ui::Focus::default(),
            closing: None,
            close_busy: false,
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
            focus_wanted: None,
            focus_seen: (None, false, false, false),
            main_collapsed: false,
            keeps_keyboard: false,
            page_ref: ElementRef::new(),
            decision_ref: ElementRef::new(),
            pane_ref: ElementRef::new(),
            preferred_window: input.window.map(|window| (window.width, window.height)),
            initial_bounds: input.bounds,
            // The first frame's guess from the saved size and panel widths,
            // until the size observer posts.
            layout: {
                let widths = split_ui::PanelWidths::of(input.panels);
                split_ui::Layout::of(
                    input.window.map_or(
                        (tokens::layout::WINDOW_WIDTH, tokens::layout::WINDOW_HEIGHT),
                        |window| (f64::from(window.width), f64::from(window.height)),
                    ),
                    widths.sidebar,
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
            main: Main::Now,
            panel: Panel::Closed,
            settings_page: Page::General,
            configure: configure_ui::ConfigureState::default(),
            catalog_seq: 0,
            editor: profiles_ui::ProfilesEditor::default(),
            settings: settings_ui::SettingsState::default(),
            startup_error: None,
            link: link_ui::LinkState::default(),
            handoff: handoff_ui::DialogState::default(),
            nav: shell_ui::ShellState {
                selection: Selection::default(),
                projects: Vec::new(),
                organization: nav::Organization::default(),
                organization_read: feed::Refresh::default(),
                queue_loading: false,
                agents: Vec::new(),
                branches: HashMap::new(),
                expanded: HashSet::new(),
                branch_revision: 0,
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
                pace: live::Pace::default(),
                pane_open: true,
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
                read_task: None,
                subscription: feed::Subscription::default(),
                docs: HashMap::new(),
                render_cache: RenderCache::default(),
                items: Rc::new(Vec::new()),
                expanded: HashSet::new(),
                composer_ref: ElementRef::new(),
                transcript_ref: ElementRef::new(),
                pending_local: None,
                waiting_label: None,
                launches: HashMap::new(),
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
                goal_error: None,
                decisions: None,
                decisions_error: None,
                sign_in_status: None,
                hold_waited: None,
                decision_at: 0,
                preview: Default::default(),
            },
            monitor: monitor_ui::MonitorState::default(),
            now: now_ui::NowState::default(),
            inbox: inbox_ui::InboxState::default(),
            usage: usage_ui::UsageState::default(),
            triggers: triggers_ui::TriggersState::default(),
            project: project_ui::ProjectState::default(),
            task: task_ui::TaskState::default(),
            assignment: assignment_ui::AssignState::default(),
            menu: menu_ui::MenuState::default(),
            pane: pane_ui::PaneState::default(),
            bulk: None,
            goal: goal_ui::GoalState::default(),
            bulk_seq: 0,
            revealed: None,
            reveal_epoch: 0,
        };
        if let Err(error) = crate::elements::install() {
            app.status = error;
        }
        if let Ok(data_dir) = app.data_dir.clone() {
            let _start = app.start_connection(data_dir, 0, context);
        }
        // On the UI thread, before its message loop runs: native signals
        // with no Reactor event (a flyout's Closed, a focus move, a caught
        // panic) reach the window through this callback.
        crate::shortcuts::observe({
            let sender = context.sender();
            move |found| {
                let _ = sender.send(Message::Shell(ShellMsg::Shortcut(found)));
            }
        });
        app.watch_foreground(context);
        app
    }

    fn update(&mut self, message: Message, context: &ComponentContext<Self>) {
        match message {
            Message::RestartWindow => self.restart_window(context),
            Message::WindowRestarted(reply) => match reply {
                // The daemon tracks the replacement's Open and observes this
                // process exiting. Don't ask it to drain on a handoff.
                Ok(()) => crate::window_place::close(),
                Err(error) => {
                    self.close_busy = false;
                    self.restart_error = Some(error);
                }
            },
            Message::WindowChoice(answer) => match (answer, self.closing.take()) {
                (ContentDialogResult::Primary, Some(_)) => crate::window_place::close(),
                (ContentDialogResult::Secondary, Some(Ok(work))) => {
                    self.request_window_close(WindowRequest::Stop(work), context)
                }
                _ => {}
            },
            Message::WindowReply(reply) => {
                self.close_busy = false;
                if matches!(&reply, Ok(work) if work.is_empty()) {
                    crate::window_place::close();
                } else {
                    self.closing = Some(reply);
                }
            }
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
            Message::Triggers(msg) => self.triggers_update(msg, context),
            Message::Handoff(msg) => self.handoff_update(msg, context),
            Message::Menu(msg) => self.menu_update(msg, context),
            Message::Move(msg) => self.move_update(msg, context),
            Message::Bulk(msg) => self.bulk_update(msg, context),
            Message::Goal(msg) => self.goal_update(msg, context),
            Message::Pane(msg) => self.pane_update(msg, context),
            Message::Reveal(item, path) => self.reveal_path(Some(item), path, context),
            Message::RevealFinished(epoch, item, result) => {
                self.reveal_finished(epoch, item, result)
            }
        }
        self.record_location();
        crate::vendor_sign_in::set_daemon_down(self.daemon_down());
        self.sync_monitor();
        self.sync_pane(context);
        self.reconcile_assignment_choices();
        self.sync_dialog(context);
        self.sync_focus(context);
        self.sync_preview(context);
    }

    fn view(&self, _input: &DesktopInput, context: &mut ViewContext<Self>) -> View {
        self.renders.set(self.renders.get() + 1);
        self.shell_view(context)
    }
}

impl DesktopApp {
    fn restart_window(&mut self, context: &ComponentContext<Self>) {
        if self.close_busy
            || self.closing.is_some()
            || self.daemon_down()
            || self.update != Ok(crate::startup::Update::Restart)
        {
            return;
        }
        let (Ok(root), Ok(image)) = (self.data_dir.clone(), self.image.clone()) else {
            return;
        };
        self.close_busy = true;
        self.restart_error = None;
        let bounds = crate::window_place::current(self.preferred_window);
        let _task = context.spawn_background(move |_| {
            Message::WindowRestarted(client::block_on(async {
                // The replacement reads the placement before creating its first frame.
                if let Some(bounds) = bounds {
                    tokio::time::timeout(
                        eliot_client::startup::startup_rpc_timeout(&root)
                            .map_err(|error| error.user_message())?,
                        crate::settings::save_window_on_close(&root, bounds),
                    )
                    .await
                    .map_err(|_| "Saving the window position timed out.")?
                    .map_err(|error| error.user_message())?;
                }
                image.restart(&root).await
            }))
        });
    }

    fn request_window_close(&mut self, request: WindowRequest, context: &ComponentContext<Self>) {
        if self.close_busy || self.closing.is_some() {
            return;
        }
        let Ok(root) = self.data_dir.clone() else {
            return crate::window_place::close();
        };
        let rpc_timeout = match eliot_client::startup::startup_rpc_timeout(&root) {
            Ok(timeout) => timeout,
            Err(error) => {
                self.set_status(error.user_message());
                return;
            }
        };
        self.close_busy = true;
        let bounds = crate::window_place::current(self.preferred_window);
        let _task = context.spawn_background(move |_| {
            let reply = client::block_on(async {
                tokio::time::timeout(rpc_timeout, async {
                    if let Some(bounds) = bounds
                        && let Err(e) = crate::settings::save_window_on_close(&root, bounds).await
                        && e.code != ErrorCode::Unavailable
                    {
                        return Err(e);
                    }
                    eliot_client::startup::window(&root, request).await
                })
                .await
            });
            Message::WindowReply(match reply {
                Ok(Ok(reply)) => Ok(reply.work),
                Ok(Err(e)) if e.code == ErrorCode::DaemonUpdateInProgress => Ok(Vec::new()),
                Ok(Err(e)) => Err(e.to_string()),
                Err(_) => Err("Swarm hasn't answered. Work may still be running.".into()),
            })
        });
    }
}

/// The placement hook lives as long as the WinUI message loop.
pub fn run(workspace: Option<PathBuf>, report_open: bool) -> Result<(), String> {
    let saved = client::data_dir()
        .ok()
        .map(|data_dir| crate::settings::saved_desktop(&data_dir))
        .unwrap_or_default();
    let window = saved.window;
    let _hook =
        crate::window_place::install(window).inspect_err(|error| crate::startup::note(error));
    App::run_component::<DesktopApp>(DesktopInput {
        report_open,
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
    })
    .map_err(|error| error.to_string())
}

//! The right panel: the monitor (an overview of what is live, by state
//! and by project, above every task as one compact row, its workers and
//! subagents nested under it). The open Agent's Details ride the
//! conversation subscription. Fleet and tree reads run only while shown.

use super::*;
use crate::monitor::MonitorRow;
use crate::ui::chat_ui::DraftAction;

#[derive(Clone, Debug)]
pub(super) enum MonitorMsg {
    MonitorLoaded(u64, Option<Box<MonitorSnapshot>>),
    /// A monitor row: open its conversation and its details.
    RowOpened(String),
    /// A lost or failed row's Resume, bound to the generation shown: open
    /// its conversation and resume it there.
    ResumeRequested(String, i64),
    /// A live row's Stop, bound to the generation shown.
    StopRequested(String, i64),
    /// A pane tab or the header's details button: select that tab, never
    /// close the pane.
    PanelChosen(Panel),
}

/// The panel's refresh chain and the Agent whose details it reads.
#[derive(Default)]
pub(super) struct MonitorState {
    pub(super) data: Monitor,
    /// Tags refreshes; a reply for an older chain is dropped.
    pub(super) epoch: u64,
    task: Option<ComponentTask>,
    refresh_gate: Arc<tokio::sync::Mutex<()>>,
    /// Refreshes in a row that reported read errors: the next waits longer.
    pace: live::Pace,
    /// The Agent whose details (and usage) each refresh reads.
    pub(super) selected: Option<String>,
    /// Read the selected Agent's usage and diagnosis at the next read.
    pub(super) detail_due: bool,
    /// The app-level attention read; separate from the panel refresh.
    pub(super) attention_task: Option<ComponentTask>,
    /// Survives a store switch so a cancelled read cannot settle its successor.
    pub(super) attention_request: u64,
    pub(super) last_snapshot: Option<std::time::Instant>,
    pub(super) replaying: bool,
    /// The hierarchy root the chain last planned the Agents tab's tree
    /// for (`None`: no tree planned).
    pub(super) tree_requested: Option<String>,
    /// When the last tree read started (or is planned to): the next waits
    /// [`monitor::LIST_PERIOD_MS`] after it, as the Agents page's reads do.
    tree_started_ms: Option<i64>,
}

impl DesktopApp {
    pub(super) fn monitor_update(&mut self, msg: MonitorMsg, context: &ComponentContext<Self>) {
        match msg {
            MonitorMsg::MonitorLoaded(epoch, snapshot) => {
                if epoch != self.monitor.epoch || !self.monitor_panel() {
                    return;
                }
                self.monitor.task = None;
                if let Some(snapshot) = snapshot {
                    if snapshot.tree.is_some() {
                        self.monitor.tree_started_ms = Some(snapshot.read_at_ms);
                    }
                    // Any read of the refresh that failed (fleet, stopped,
                    // tree, losses) asks whether the
                    // daemon runs (itself paced) and waits longer before the
                    // next, with the same growing pauses as every retry.
                    let failed = snapshot.failed();
                    self.monitor.data.apply(*snapshot);
                    // Fleet samples and counts have no journal event.
                    let delay = self.monitor.pace.next(!failed, monitor::LIST_PERIOD_MS);
                    if failed {
                        self.link_suspect(context);
                    } else {
                        self.link_answered();
                    }
                    // The next read waits on its own worker: a timer message
                    // would render the whole window for nothing.
                    self.read_monitor(delay, context);
                }
            }
            MonitorMsg::RowOpened(id) => {
                let agent = self
                    .nav
                    .agents
                    .iter()
                    .find(|agent| agent.id == id)
                    .cloned()
                    .or_else(|| {
                        // A live row, or a Recently stopped one.
                        let data = &self.monitor.data;
                        data.tree
                            .rows
                            .iter()
                            .find(|row| row.id == id)
                            .map(row_agent)
                    });
                if let Some(agent) = agent {
                    self.shell_update(ShellMsg::AgentOpened(agent.clone()), context);
                    self.show_details(&agent.id, context);
                }
            }
            MonitorMsg::ResumeRequested(id, generation) => {
                if self.submitting() {
                    return;
                }
                self.monitor_update(MonitorMsg::RowOpened(id.clone()), context);
                self.chat_update(
                    ChatMsg::DraftRequested(DraftAction::Resume {
                        agent: id,
                        generation,
                    }),
                    context,
                );
            }
            MonitorMsg::StopRequested(id, generation) => {
                self.stop_agent(&id, generation, context);
            }
            MonitorMsg::PanelChosen(panel) => self.choose_panel(panel, context),
        }
    }

    /// Select a pane tab. Details shows the open task's Agent, else the one
    /// chosen in the Monitor (without either it stays where it is); the
    /// other tabs show the open task. Only [`Self::close_panel`] closes the
    /// pane.
    pub(super) fn choose_panel(&mut self, panel: Panel, context: &ComponentContext<Self>) {
        match panel {
            Panel::Details => {
                if let Some(agent) = self.details_agent() {
                    self.show_details(&agent, context);
                }
            }
            Panel::Changes | Panel::Agents | Panel::Terminal => self.open_tab(panel, context),
            Panel::Closed => {}
        }
    }

    /// The Agent the Details tab shows: the open task's, else the one
    /// chosen in the Monitor.
    fn details_agent(&self) -> Option<String> {
        self.selected_agent_id()
            .or_else(|| self.monitor.selected.clone())
    }

    /// Open the details of `agent` in the right panel.
    pub(super) fn show_details(&mut self, agent: &str, context: &ComponentContext<Self>) {
        let changed = self.monitor.selected.as_deref() != Some(agent);
        if changed {
            self.monitor.selected = Some(agent.to_owned());
            self.monitor.data.detail_errors.clear();
            self.monitor.detail_due = true;
        }
        // Another tab ran the chain with its own reads: read Details now.
        let was_closed = !self.monitor_panel() || self.panel != Panel::Details;
        self.panel = Panel::Details;
        if was_closed || changed {
            self.start_monitor(context);
        }
    }

    pub(super) fn chat_details_shown(&self) -> bool {
        self.panel_shown() && self.panel == Panel::Details
    }

    /// Only fleet and tree views have their own sampling cadence.
    pub(super) fn monitor_panel(&self) -> bool {
        self.panel_shown() && self.panel == Panel::Agents
    }

    /// After every update: neither the Agents page nor its tree shows any
    /// more, so the running read (a wait or a read) is cancelled now
    /// rather than at its next result.
    pub(super) fn sync_monitor(&mut self) {
        if !self.monitor_panel() && self.monitor.task.is_some() {
            self.stop_monitor_refresh();
        }
    }

    /// Close the panel: no refresh, no render work.
    pub(super) fn close_panel(&mut self) {
        self.panel = Panel::Closed;
        self.stop_monitor_refresh();
    }

    pub(super) fn stop_monitor_refresh(&mut self) {
        self.monitor.epoch += 1;
        if let Some(task) = self.monitor.task.take() {
            task.cancel();
        }
    }

    /// Read while the panel is open, keeping the last successful data visible.
    pub(super) fn start_monitor(&mut self, context: &ComponentContext<Self>) {
        self.read_monitor(0, context);
    }

    /// One refresh after `delay_ms` (the next one is planned when it lands).
    /// While no daemon answers nothing is read; the reconnect reads again.
    pub(super) fn read_monitor(&mut self, delay_ms: u64, context: &ComponentContext<Self>) {
        if let Some(task) = self.monitor.task.take() {
            task.cancel();
        }
        // The task's tree only while the pane's Agents tab shows; noted
        // first, so the pane does not ask again while the daemon is down.
        let shown = self.panel_shown();
        let tree = self
            .tree_root()
            .filter(|_| shown && self.panel == Panel::Agents);
        self.monitor.tree_requested = tree.clone();
        if self.daemon_down() {
            return;
        }
        self.monitor.epoch += 1;
        if self.chat_details_shown() {
            self.refresh_chat(context);
            return;
        }
        let data_dir = match self.data_dir.clone() {
            Ok(data_dir) => data_dir,
            Err(error) => {
                self.monitor.data.errors = vec![format!("no data directory: {error}")];
                return;
            }
        };
        let epoch = self.monitor.epoch;
        // A tree read starts at least LIST_PERIOD_MS after the last one,
        // however it is asked for (an event, the tab, a selection,
        // Refresh), as the Agents page's scheduled reads do; a scheduled
        // delay counts.
        let now = crate::handoff::now_ms();
        let spacing_ms = match (&tree, self.monitor.tree_started_ms) {
            (Some(_), Some(started)) => {
                u64::try_from(started.saturating_add(monitor::LIST_PERIOD_MS as i64) - now)
                    .unwrap_or(0)
                    .saturating_sub(delay_ms)
            }
            _ => 0,
        };
        if tree.is_some() {
            self.monitor.tree_started_ms = Some(now + (delay_ms + spacing_ms) as i64);
        }
        let plan = monitor::RefreshPlan { tree };
        let refresh_gate = self.monitor.refresh_gate.clone();
        self.monitor.task = Some(context.spawn_background(move |cancel| {
            let cancelled = || cancel.is_cancelled();
            let snapshot = client::block_on(async {
                if delay_ms + spacing_ms > 0
                    && !feed::pause(delay_ms + spacing_ms, &cancelled).await
                {
                    return None;
                }
                while crate::window_place::hidden() {
                    if !feed::pause(monitor::HIDDEN_CHECK_MS, &cancelled).await {
                        return None;
                    }
                }
                // A cancelled epoch may still have an IPC read in flight.
                let _guard = refresh_gate.lock().await;
                if cancelled() {
                    return None;
                }
                monitor::refresh(&data_dir, plan, &cancelled).await
            });
            Message::Monitor(MonitorMsg::MonitorLoaded(epoch, snapshot.map(Box::new)))
        }));
    }

    /// One Agent of the pane's tree; `now` is the snapshot's read time, so
    /// the row changes only with a snapshot.
    pub(super) fn row_entry(
        &self,
        row: &MonitorRow,
        selected: Option<&str>,
        now: i64,
    ) -> monitor_view::RowEntry {
        let data = &self.monitor.data;
        let incident = data
            .incident(row)
            .filter(|_| row.state != eliot_core::AgentState::Stopped);
        // The open attention report, why it ended, the status line, else
        // its state and how long it has been quiet.
        let (activity, attention) = if let Some(incident) = incident {
            (incident.words(now), true)
        } else if row.resumable() {
            (row.status_words().to_owned(), false)
        } else if let Some(status) = &row.status_line {
            (status.clone(), data.needs_attention(row))
        } else if row.native_child {
            (row.operation(), false)
        } else {
            (
                format!("{} · {}", row.status_words(), row.quiet(now).label()),
                false,
            )
        };
        monitor_view::RowEntry {
            title: self.agent_title(&row.id),
            model: crate::picker::harness_model_label(&row.harness, row.model.as_deref()),
            activity,
            attention,
            selected: selected == Some(row.id.as_str()),
            observed: row.native_child,
            stop: (!row.native_child && !row.ended())
                .then(|| self.stop_button(&row.id, row.generation))
                .flatten(),
        }
    }

    /// Details (§11.3, `Finished.dc.html`): the open Agent in native
    /// Expander sections (Summary, Task, Goal, Work, Mail, What went wrong,
    /// Activity & resources, Context, Heavy work, Technical); Summary open,
    /// the technical blocks closed, a section that does not apply hidden.
    /// Ids and readback text live here, not in the conversation. Moving it
    /// under another task is a menu action ([`super::move_ui`]).
    pub(super) fn details_view(&self, context: &mut ViewContext<Self>) -> Option<View> {
        let id = self.monitor.selected.clone()?;
        let mut items: Vec<KeyedView> = Vec::new();
        let mut technical = vec![format!("ID {id}")];
        let data = &self.monitor.data;
        let now = crate::handoff::now_ms();

        // The Agent: from the open conversation's detail when it is this
        // Agent, else the monitor's read.
        let detail = self
            .chat
            .detail
            .as_ref()
            .filter(|_| self.selected_agent_id().as_deref() == Some(id.as_str()));
        let generation = detail
            .map(|detail| detail.agent().generation)
            .or_else(|| self.find_agent(&id).map(|agent| agent.generation));
        let cached = data.detail.as_ref().filter(|cached| {
            let agent = &cached.read.agent.agent;
            agent.id == id && generation.is_none_or(|generation| agent.generation == generation)
        });
        let read = cached.map(|cached| &cached.read);
        let reply = detail
            .map(|detail| &detail.reply)
            .or_else(|| read.map(|read| &read.agent));
        let identity = reply.map(|reply| &reply.agent);
        let previous_generation = data
            .row(&id)
            .is_some_and(|row| generation.is_some_and(|generation| row.generation != generation));
        let resources_at = data
            .read_at_ms
            .filter(|_| !previous_generation && data.row(&id).is_some());
        let read_at = cached
            .map(monitor::CachedDetail::oldest_read_ms)
            .into_iter()
            .chain(resources_at)
            .min();
        if let Some(status) = monitor::read_status(read_at, now) {
            items.push(KeyedView::new(
                "refresh",
                controls::secondary(status).text_wrapping(TextWrapping::Wrap),
            ));
        }
        let errors: Vec<_> = data
            .detail_errors
            .iter()
            .map(String::as_str)
            .chain(data.read_errors())
            .collect();
        if !errors.is_empty() {
            items.push(KeyedView::new(
                "read-errors",
                controls::secondary(format!("Some reads failed: {}", errors.join(" · ")))
                    .foreground(ThemeBrush::SystemCritical)
                    .text_wrapping(TextWrapping::Wrap),
            ));
        }
        // No cached read and no error yet: the first read is still due.
        let pending = data.detail_errors.is_empty();

        let body = match reply {
            Some(reply) => identity_summary(reply, detail.map(|detail| &detail.settings)),
            None if pending => controls::body("Reading…"),
            None => controls::body("Details unavailable."),
        }
        .text_wrapping(TextWrapping::Wrap)
        .is_text_selection_enabled(true);
        if let Some(status) = detail.and_then(|detail| {
            self.configure
                .status_for(&id, detail.agent().generation, self.chat.epoch)
        }) {
            technical.push(format!("Last configure: {status}"));
        }
        let mut summary: Vec<KeyedView> = vec![KeyedView::new("lines", body)];
        // How the profile was chosen: the routing decision frozen at
        // admission; the skipped candidates go to Technical.
        if let Some(agent) = identity {
            let profile = detail.map_or(&agent.profile, |detail| &detail.settings.profile);
            let chosen = match &agent.profile_choice {
                Some(decision) => {
                    let (headline, skipped) = crate::settings_model::decision_lines(decision);
                    technical.extend(skipped);
                    headline.replacen("Routing picks", "Routing picked", 1)
                }
                None if profile.starts_with("adhoc-") => "You, by app and model".to_owned(),
                // The summary's Preset line already says it.
                None => String::new(),
            };
            if !chosen.is_empty() {
                summary.push(KeyedView::new(
                    "chosen",
                    page_ui::kv_text("Chosen by", chosen),
                ));
            }
        }
        // Where it works: its project (a chat has none), its folders (each
        // opens in File Explorer) and its branch.
        let sidebar_row = self.find_agent(&id);
        let (project_id, workspace) = match identity {
            Some(agent) => (Some(agent.project.clone()), agent.workspace.clone()),
            None => (
                sidebar_row.map(|agent| agent.project_id.clone()),
                sidebar_row.and_then(|agent| agent.workspace.clone()),
            ),
        };
        let workspace = workspace.filter(|workspace| !workspace.is_empty());
        let registered = project_id
            .as_deref()
            .and_then(|id| self.nav.projects.iter().find(|project| project.id == id));
        let chat = sidebar_row.is_some_and(|agent| agent.chat)
            || read.is_some_and(|read| read.agent.agent.chat);
        let place = match registered {
            Some(project) => Some(self.project_label(project)),
            None => workspace.as_deref().map(|folder| self.place_title(folder)),
        };
        if let Some(place) = place.filter(|_| !chat) {
            summary.push(KeyedView::new(
                "project",
                page_ui::kv_text("Project", place),
            ));
        }
        let project_folder = registered
            .map(|project| project.workspace.clone())
            .or_else(|| workspace.clone())
            .filter(|folder| !folder.is_empty());
        if let Some(project_folder) = &project_folder {
            if let Some(worktree) = workspace
                .clone()
                .filter(|workspace| nav::path_key(workspace) != nav::path_key(project_folder))
            {
                summary.push(KeyedView::new(
                    "worktree",
                    self.path_row(context, "Worktree", "", &worktree),
                ));
            }
            summary.push(KeyedView::new(
                "project-folder",
                self.path_row(context, "Project folder", "", project_folder),
            ));
        }
        let branch = detail
            .and_then(|detail| detail.agent().branch.clone())
            .or_else(|| read.and_then(|read| read.agent.agent.branch.clone()));
        if let Some(branch) = &branch {
            summary.push(KeyedView::new(
                "branch",
                page_ui::kv_text("Branch", branch.clone()),
            ));
        }
        let created = identity.map(|agent| agent.created_at).filter(|at| *at > 0);
        if let Some(created) = created.and_then(monitor::last_read_label) {
            summary.push(KeyedView::new(
                "started",
                page_ui::kv_text("Started", created.replacen("Last read ", "", 1)),
            ));
        }
        // Its last confirmed model progress (the daemon's liveness read).
        let progressed = read
            .and_then(|read| match &read.agent.observation {
                eliot_core::api::ObservationView::Data(data) => data.liveness.last_model_progress,
                eliot_core::api::ObservationView::Unavailable { .. } => None,
            })
            .or_else(|| data.row(&id).and_then(|row| row.last_progress_at));
        if let Some(at) = progressed {
            summary.push(KeyedView::new(
                "activity",
                page_ui::kv_text(
                    "Last activity",
                    format!("{} ago", monitor::elapsed_label(now.saturating_sub(at))),
                ),
            ));
        }
        let parent = detail
            .and_then(|detail| detail.agent().parent.clone())
            .or_else(|| read.and_then(|read| read.agent.agent.parent.clone()));
        if let Some(parent) = parent {
            summary.push(KeyedView::new(
                "parent",
                page_ui::kv_text("Parent", self.agent_title(&parent)),
            ));
        }
        // Copy the path and the ID, each on its own.
        let mut copies: Vec<KeyedView> = Vec::new();
        if let Some(folder) = workspace.clone().or_else(|| project_folder.clone()) {
            copies.push(KeyedView::new(
                "copy-path",
                controls::text_button()
                    .automation_name(format!("Copy path {}", nav::display_path(&folder)))
                    .on_click(
                        context.message(Message::Pane(super::pane_ui::PaneMsg::CopyPath(folder))),
                    )
                    .content(controls::icon_label(controls::glyph::COPY, "Copy path")),
            ));
        }
        copies.push(KeyedView::new(
            "copy-id",
            controls::text_button()
                .automation_name(format!("Copy ID {id}"))
                .on_click(
                    context.message(Message::Pane(super::pane_ui::PaneMsg::CopyPath(id.clone()))),
                )
                .content(controls::icon_label(controls::glyph::COPY, "Copy ID")),
        ));
        summary.push(KeyedView::new(
            "copies",
            StackPanel::new()
                .orientation(Orientation::Horizontal)
                .spacing(tokens::spacing::SM)
                .keyed_children(copies),
        ));
        items.push(KeyedView::new(
            "summary",
            self.details_section("summary", "Summary", summary, context),
        ));

        // Task: the run's Git task record (`binding.list`/`binding.get`, read
        // while the section is open): the task text's first page and the
        // record's coverage, then the related data the readback holds
        // (profile, Goal and check).
        let run = generation.map(|generation| (id.clone(), generation));
        let goal = generation
            .filter(|generation| {
                self.bound_detail()
                    .is_ok_and(|detail| detail.agent().generation == *generation)
            })
            .and_then(|_| self.shown_goal(&id));
        let mut task: Vec<KeyedView> = Vec::new();
        let record = run
            .as_ref()
            .and_then(|run| self.pane.task_record.shown(run));
        if let Some(Ok(super::pane_ui::TaskRecord {
            newest: Some(newest),
            ..
        })) = record
        {
            technical.push(format!(
                "Task record {} at {}",
                newest.item.task_ref, newest.revision
            ));
        }
        if self.pane.section_open("task") {
            task.extend(task_record_views(
                record,
                &context.message(Message::Pane(super::pane_ui::PaneMsg::Refresh)),
            ));
        }
        // Related data (the branch is in Summary, the base in Work).
        if let Some(detail) = detail {
            task.push(KeyedView::new(
                "profile",
                page_ui::kv_text("Profile", detail.settings.profile.clone()),
            ));
        }
        if let Some(goal) = goal.flatten() {
            task.push(KeyedView::new(
                "goal",
                page_ui::kv_text("Goal", goal.definition.text.clone()),
            ));
            if !goal.definition.check.is_empty() {
                task.push(KeyedView::new(
                    "check",
                    page_ui::kv_text("Check", goal.definition.check.join(" ")),
                ));
            }
        }
        items.push(KeyedView::new(
            "task",
            self.details_section("task", "Task", task, context),
        ));

        // Goal: its state, rounds and turns of the budget, cost, the check
        // and its last result, cadence and scope, with the controls the
        // daemon has.
        let mut goal_rows: Vec<KeyedView> = Vec::new();
        match goal {
            None => goal_rows.push(KeyedView::new("reading", controls::secondary("Reading…"))),
            Some(None) => {
                goal_rows.push(KeyedView::new("none", controls::secondary("No goal.")));
                goal_rows.push(self.goal_action(&id, false, context));
            }
            Some(Some(goal)) => {
                goal_rows.extend(goal_lines(goal, now));
                goal_rows.push(self.goal_action(&id, true, context));
            }
        }
        items.push(KeyedView::new(
            "goal",
            self.details_section("goal", "Goal", goal_rows, context),
        ));

        // Work: the Git base and head, whether Swarm manages the worktree,
        // the commits ahead and the Git-aware work summary of this
        // generation (an open `no_code_progress` report in the attention
        // tone), then its claims (`claim.list`, read while the section is
        // open). Hidden when none of it applies.
        let row = data
            .row(&id)
            .filter(|row| generation.is_none_or(|generation| row.generation == generation));
        let work = read
            .and_then(|read| read.agent.work.as_ref())
            .or_else(|| row.and_then(|row| row.work.as_ref()))
            .or_else(|| self.find_agent(&id).and_then(|agent| agent.work.as_deref()));
        let no_code = row
            .filter(|row| row.state != eliot_core::AgentState::Stopped)
            .and_then(|row| data.incident(row))
            .filter(|incident| incident.no_code());
        let observed = read.and_then(|read| match &read.agent.observation {
            eliot_core::api::ObservationView::Data(data) => Some(data),
            eliot_core::api::ObservationView::Unavailable { .. } => None,
        });
        let git = observed.and_then(|observed| match &observed.git {
            eliot_core::api::GitView::Data(git) => Some(git),
            _ => None,
        });
        let mut work_rows: Vec<KeyedView> = Vec::new();
        let base_ref = detail
            .and_then(|detail| detail.agent().base_ref.clone())
            .or_else(|| read.and_then(|read| read.agent.agent.base_ref.clone()));
        let base_oid = read
            .and_then(|read| read.agent.agent.base_oid.clone())
            .or_else(|| git.and_then(|git| git.base_oid.clone()));
        let base = match (base_ref, base_oid) {
            (Some(name), Some(oid)) => Some(format!("{name} · {}", short_oid(&oid))),
            (Some(name), None) => Some(name),
            (None, Some(oid)) => Some(short_oid(&oid).to_owned()),
            (None, None) => None,
        };
        if let Some(base) = base {
            work_rows.push(KeyedView::new("base", page_ui::kv_text("Base", base)));
        }
        if let Some(head) = git.and_then(|git| git.head.as_deref()) {
            work_rows.push(KeyedView::new(
                "head",
                page_ui::kv_text("Head", short_oid(head).to_owned()),
            ));
        }
        if observed.is_some_and(|observed| {
            matches!(
                observed.workspace,
                Some(eliot_core::api::WorkspaceView::Data(_))
            )
        }) {
            work_rows.push(KeyedView::new(
                "managed",
                page_ui::kv_text("Worktree", "Managed worktree"),
            ));
        }
        if let Some(ahead) = work.and_then(|work| work.commits_ahead) {
            work_rows.push(KeyedView::new(
                "ahead",
                page_ui::kv_text("Ahead", eliot_core::count_words(ahead, "commit", "commits")),
            ));
        }
        if let Some(incident) = no_code {
            work_rows.push(KeyedView::new(
                "no-code",
                controls::body(incident.words(now))
                    .foreground(ThemeBrush::SystemCritical)
                    .text_wrapping(TextWrapping::Wrap)
                    .is_text_selection_enabled(true),
            ));
        }
        if let Some(work) = work {
            let lines = monitor::work_detail_lines(work, now);
            if !lines.is_empty() {
                work_rows.push(KeyedView::new(
                    "summary",
                    controls::body(lines.join("\n"))
                        .text_wrapping(TextWrapping::Wrap)
                        .is_text_selection_enabled(true),
                ));
            }
        }
        let record = run
            .as_ref()
            .and_then(|run| self.pane.work_record.shown(run));
        let applies = !work_rows.is_empty() || workspace.is_some() || branch.is_some();
        if self.pane.section_open("work") {
            work_rows.extend(work_record_views(
                record,
                &context.message(Message::Pane(super::pane_ui::PaneMsg::Refresh)),
            ));
        }
        if applies || !work_rows.is_empty() {
            items.push(KeyedView::new(
                "work",
                self.details_section("work", "Work", work_rows, context),
            ));
        }

        // Mail: this Agent's unread mail, read-only (reading marks nothing).
        let mut mail: Vec<KeyedView> = Vec::new();
        match read.map(|read| &read.mail) {
            None => mail.push(KeyedView::new("reading", controls::secondary("Reading…"))),
            Some(Err(error)) if error.is_empty() => {
                mail.push(KeyedView::new("reading", controls::secondary("Reading…")));
            }
            Some(Err(error)) => mail.push(KeyedView::new(
                "error",
                page_ui::error_line(format!("Mail not read: {error}")),
            )),
            Some(Ok(inbox)) if inbox.deliveries.is_empty() => {
                mail.push(KeyedView::new(
                    "none",
                    controls::secondary("No unread mail."),
                ));
            }
            Some(Ok(inbox)) => {
                for delivery in &inbox.deliveries {
                    let sender = match delivery.sender.as_str() {
                        "owner" => "You".to_owned(),
                        sender if sender.starts_with('a') => self.agent_title(sender),
                        sender => sender.to_owned(),
                    };
                    let thread = delivery
                        .thread
                        .as_deref()
                        .map_or_else(String::new, |thread| format!(" · {thread}"));
                    let age = monitor::elapsed_label(now.saturating_sub(delivery.admitted_at));
                    mail.push(KeyedView::new(
                        delivery.delivery_id.clone(),
                        StackPanel::new()
                            .spacing(tokens::spacing::ROW_GAP)
                            .children((
                                controls::text(
                                    format!("{sender}{thread} · {age} ago"),
                                    tokens::text::LABEL,
                                ),
                                controls::body(delivery.text.clone())
                                    .text_wrapping(TextWrapping::Wrap)
                                    .max_lines(4)
                                    .is_text_selection_enabled(true),
                            )),
                    ));
                }
                if inbox.next.is_some() && inbox.deliveries.len() >= monitor::MAIL_ROWS {
                    mail.push(KeyedView::new(
                        "more",
                        controls::secondary(format!("The first {} are shown.", monitor::MAIL_ROWS)),
                    ));
                }
            }
        }
        items.push(KeyedView::new(
            "mail",
            self.details_section("mail", "Mail", mail, context),
        ));

        // What went wrong: why and where the Agent last failed, in one line
        // (the full chain lives behind `swarm why`), its recovery (Resume
        // for a lost or failed run, bound to that run) and Copy details.
        let diagnosis = read.and_then(|read| read.diagnosis.as_ref().ok());
        if let Some(line) = diagnosis.and_then(monitor::diagnosis_line) {
            let mut actions: Vec<KeyedView> = Vec::new();
            // The run to resume: the open conversation's readback, else
            // the Monitor's row, when it is lost or failed and idle.
            let resume = match detail {
                Some(detail) => (matches!(
                    detail.agent().state,
                    eliot_core::AgentState::Lost | eliot_core::AgentState::Failed
                ) && !detail.agent().observe_only
                    && detail.agent().active_turn.is_none())
                .then_some(detail.agent().generation),
                None => row.filter(|row| row.resumable()).map(|row| row.generation),
            };
            if let Some(generation) = resume {
                actions.push(KeyedView::new(
                    "resume",
                    controls::tonal()
                        .is_enabled(!self.submitting())
                        .automation_name(format!("Resume run {generation}"))
                        .on_click(
                            context.message(Message::Monitor(MonitorMsg::ResumeRequested(
                                id.clone(),
                                generation,
                            ))),
                        )
                        .content(controls::label("Resume")),
                ));
            }
            // The whole block, as the label promises: every step, code,
            // where, origin and the Owner's action.
            let details = diagnosis.map_or_else(
                || line.clone(),
                |reply| {
                    monitor::diagnosis_details(
                        reply,
                        resume
                            .map(|generation| format!("Resume run {generation}"))
                            .as_deref(),
                    )
                },
            );
            actions.push(KeyedView::new(
                "copy",
                controls::text_button()
                    .automation_name("Copy details")
                    .on_click(context.message(Message::Pane(super::pane_ui::PaneMsg::Copy(
                        "the details".to_owned(),
                        details,
                    ))))
                    .content(controls::icon_label(controls::glyph::COPY, "Copy details")),
            ));
            items.push(KeyedView::new(
                "diagnosis",
                self.details_section(
                    "wrong",
                    "What went wrong",
                    vec![
                        KeyedView::new(
                            "line",
                            controls::body(line)
                                .text_wrapping(TextWrapping::Wrap)
                                .is_text_selection_enabled(true),
                        ),
                        KeyedView::new(
                            "actions",
                            StackPanel::new()
                                .orientation(Orientation::Horizontal)
                                .spacing(tokens::spacing::SM)
                                .keyed_children(actions),
                        ),
                    ],
                    context,
                ),
            ));
        }

        // The conversation's retained coverage and the feed: only what is
        // unusual (older turns not loaded, pruned activity, a feed that is
        // not live).
        if let Some(convo) = self.chat.convo.as_ref().filter(|convo| convo.agent() == id) {
            technical.extend(convo.coverage().notes(convo.inputs_unavailable()));
            if !matches!(
                self.chat.live,
                LiveStatus::Live | LiveStatus::Idle | LiveStatus::Loading
            ) {
                technical.push(format!("Live updates: {}", self.chat.live.label()));
            }
        }

        // Built only while the section is open (§11.3: shown only when
        // needed).
        let resources = if !self.pane.section_open("resources") {
            Vec::new()
        } else if previous_generation {
            vec![KeyedView::new(
                "new-session",
                controls::secondary("No resource sample for this session yet."),
            )]
        } else {
            monitor_view::resource_views(data, &id, read.map(|read| &read.agent.observation))
        };
        items.push(KeyedView::new(
            "resources",
            self.details_section(
                "resources",
                "Activity & resources",
                vec![KeyedView::new(
                    "views",
                    StackPanel::new()
                        .spacing(tokens::spacing::MD)
                        .keyed_children(resources),
                )],
                context,
            ),
        ));

        // Context: the fill and the session's tokens, then what Swarm
        // loads (project instructions and the owner rules' delivery).
        let mut context_rows: Vec<KeyedView> = Vec::new();
        if let Some(fill) = detail.and_then(UiDetail::context) {
            context_rows.push(KeyedView::new(
                "used",
                page_ui::kv_text(
                    "Used",
                    match (fill.used, fill.window) {
                        (Some(used), Some(window)) => format!(
                            "{} of {} tokens",
                            monitor::group(used),
                            monitor::group(window)
                        ),
                        (Some(used), None) => {
                            format!("{} tokens (window not reported)", monitor::group(used))
                        }
                        (None, window) => format!(
                            "not reported{}",
                            window.map_or_else(String::new, |window| format!(
                                " (window {} tokens)",
                                monitor::group(window)
                            ))
                        ),
                    },
                ),
            ));
            // A meter only against a known window.
            if let Some(percent) = fill.percent() {
                context_rows.push(KeyedView::new("meter", controls::meter(percent, false)));
            }
        }
        let usage = match read {
            Some(read) => monitor_view::usage_lines(read),
            None if pending => vec!["Reading…".to_owned()],
            None => vec!["Usage unavailable.".to_owned()],
        };
        context_rows.push(KeyedView::new(
            "usage",
            controls::body(usage.join("\n"))
                .text_wrapping(TextWrapping::Wrap)
                .is_text_selection_enabled(true),
        ));
        if let Some(rules) = read.and_then(|read| read.agent.owner_rules_delivery.as_ref()) {
            context_rows.push(KeyedView::new(
                "rules",
                Border::new()
                    .content(page_ui::kv_text(
                        "Owner rules",
                        if rules.delivered {
                            "Delivered"
                        } else {
                            "Not delivered"
                        },
                    ))
                    .tooltip(format!("Revision {}", rules.revision)),
            ));
        }
        if let Some(lines) = detail
            .and_then(|detail| monitor_view::project_instruction_lines(&detail.reply))
            .or_else(|| read.and_then(|read| monitor_view::project_instruction_lines(&read.agent)))
        {
            context_rows.push(KeyedView::new(
                "instructions-head",
                controls::text("Project instructions", tokens::text::LABEL),
            ));
            context_rows.push(KeyedView::new(
                "instructions",
                controls::body(lines.join("\n"))
                    .text_wrapping(TextWrapping::Wrap)
                    .is_text_selection_enabled(true),
            ));
        }
        items.push(KeyedView::new(
            "context",
            self.details_section("context", "Context", context_rows, context),
        ));

        // Heavy work: only when heavy episodes were recorded.
        if let Some(heavy) = read.and_then(monitor_view::heavy_work) {
            items.push(KeyedView::new(
                "heavy",
                self.details_section(
                    "heavy",
                    "Heavy work",
                    vec![KeyedView::new(
                        "lines",
                        controls::body(heavy)
                            .text_wrapping(TextWrapping::Wrap)
                            .is_text_selection_enabled(true),
                    )],
                    context,
                ),
            ));
        }

        // Technical: ids, the generation, routing's skipped candidates,
        // coverage notes, with Copy.
        match (read, detail) {
            (Some(read), _) => {
                technical.push(format!("Generation {}", read.agent.agent.generation));
                if let Some(native) = &read.agent.agent.native_ref {
                    technical.push(format!("Native session {native}"));
                }
                technical.push(format!("Profile {}", read.agent.agent.profile));
            }
            (None, Some(detail)) => {
                technical.push(format!("Generation {}", detail.agent().generation));
                technical.push(format!("Profile {}", detail.settings.profile));
            }
            (None, None) => {}
        }
        let text = technical.join("\n");
        items.push(KeyedView::new(
            "technical",
            self.details_section(
                "technical",
                "Technical",
                vec![
                    KeyedView::new(
                        "lines",
                        controls::body(text.clone())
                            .text_wrapping(TextWrapping::Wrap)
                            .is_text_selection_enabled(true),
                    ),
                    KeyedView::new(
                        "copy",
                        controls::text_button()
                            .horizontal_alignment(HorizontalAlignment::Left)
                            .automation_name("Copy diagnostic details")
                            .on_click(context.message(Message::Pane(
                                super::pane_ui::PaneMsg::Copy(
                                    "the diagnostic details".to_owned(),
                                    text,
                                ),
                            )))
                            .content(controls::icon_label(
                                controls::glyph::COPY,
                                "Copy diagnostic details",
                            )),
                    ),
                ],
                context,
            ),
        ));

        Some(self.pane_body("Agent details", items))
    }
}

/// Chat includes next-turn settings; the monitor fallback reports only the
/// effective model and names any waiting requests before the access line.
fn identity_summary(reply: &AgentGetResponse, chat: Option<&configure::Settings>) -> TextBlock {
    let agent = &reply.agent;
    let harness = crate::picker::harness_label(&agent.harness);
    let mut lines = vec![format!(
        "{harness} · {}",
        eliot_core::agent_verdict(agent.state, None).label
    )];
    let fallback;
    let settings = match chat {
        Some(settings) => settings,
        None => {
            fallback = configure::Settings::from_reply(reply);
            &fallback
        }
    };
    let access = format!("Access: {}", launch_ui::agent_access_label(settings));
    let spoken = if chat.is_some() {
        lines.extend(settings.lines());
        lines.push(access.clone());
        settings.spoken_lines()
    } else {
        let model = |words: fn(&str) -> String| match (
            &settings.effective_model,
            &settings.effective_effort,
        ) {
            (Some(model), Some(effort)) => format!("{model} · {} effort", words(effort)),
            (Some(model), None) => model.clone(),
            _ => format!("Model not reported by {harness} yet"),
        };
        lines.push(model(|effort| {
            crate::picker::effort_label(effort).to_owned()
        }));
        vec![model(crate::picker::effort_name)]
    };
    if !settings.profile.starts_with("adhoc-") {
        lines.push(format!("Preset {}", settings.profile));
    }
    if agent.observe_only {
        lines.push(format!(
            "{harness} runs this one itself: Swarm shows it but cannot steer or stop it."
        ));
    }
    if agent.active_turn.is_some() {
        lines.push("Working on a turn".to_owned());
    }
    if chat.is_none() {
        match agent.pending.len() {
            0 => {}
            1 => lines.push("1 request waits for you".to_owned()),
            many => lines.push(format!("{many} requests wait for you")),
        }
        lines.push(access);
    }
    let body = controls::body(lines.join("\n"));
    if lines.iter().skip(1).take(spoken.len()).eq(&spoken) {
        return body;
    }
    for (line, words) in lines.iter_mut().skip(1).zip(spoken) {
        *line = words;
    }
    body.automation_name(lines.join("\n"))
}

/// The Goal section's facts: its state, rounds and turns against the
/// budget, the turns without progress, cost, the check and its last
/// result, cadence and scope; facts it does not have are left out.
fn goal_lines(goal: &eliot_core::api::GoalView, now: i64) -> Vec<KeyedView> {
    let definition = &goal.definition;
    let counters = &goal.counters;
    let (label, reason) = goal_ui::status(goal);
    let state = reason.map_or_else(|| label.to_owned(), |why| format!("{label} · {why}"));
    let mut rows = vec![KeyedView::new("state", page_ui::kv_text("State", state))];
    rows.push(KeyedView::new(
        "rounds",
        page_ui::kv_text(
            "Rounds",
            match definition.max_rounds {
                Some(max) => format!("{} of {max}", counters.rounds),
                None => counters.rounds.to_string(),
            },
        ),
    ));
    let turns = counters.turns_used;
    rows.push(KeyedView::new(
        "turns",
        page_ui::kv_text(
            "Turns",
            match definition.max_turns {
                Some(max) => format!("{turns} of {max}"),
                None => turns.to_string(),
            },
        ),
    ));
    if let Some(max) = definition.max_without_progress {
        rows.push(KeyedView::new(
            "progress",
            page_ui::kv_text(
                "Same result",
                format!("{} of {max} rounds", counters.consecutive_same_output),
            ),
        ));
    }
    if !definition.check.is_empty() {
        rows.push(KeyedView::new(
            "check",
            page_ui::kv_text("Check", definition.check.join(" ")),
        ));
    }
    if let Some(code) = counters.last_exit_code {
        let at = counters.last_check_at.map_or_else(String::new, |at| {
            format!(" · {} ago", monitor::elapsed_label(now.saturating_sub(at)))
        });
        rows.push(KeyedView::new(
            "last",
            page_ui::kv_text(
                "Last result",
                if code == 0 {
                    format!("Passed{at}")
                } else {
                    format!("Failed · exit {code}{at}")
                },
            ),
        ));
    }
    if goal.cost_status != "none" && !goal.cost_status.is_empty() {
        rows.push(KeyedView::new(
            "cost",
            page_ui::kv_text("Cost", goal.cost_status.replace('_', " ")),
        ));
    }
    if let Some(cadence) = definition.cadence_ms {
        rows.push(KeyedView::new(
            "cadence",
            page_ui::kv_text(
                "Cadence",
                format!("every {}", monitor::elapsed_label(cadence)),
            ),
        ));
    }
    if !definition.scope.is_empty() {
        rows.push(KeyedView::new(
            "scope",
            page_ui::kv_text("Scope", definition.scope.join(", ")),
        ));
    }
    rows
}

/// A Git object ID as Details shows it: its first 12 hex digits.
fn short_oid(oid: &str) -> &str {
    oid.get(..12).unwrap_or(oid)
}

/// Details › Task's record views (§11.3): the newest task record's text,
/// its first page, and the record's coverage from its manifest; the
/// record's absence, the read's failure, or that it is still read. Never
/// a reconstruction from the conversation.
fn task_record_views(
    record: Option<&Result<super::pane_ui::TaskRecord, String>>,
    retry: &Callback<()>,
) -> Vec<KeyedView> {
    let record = match record {
        None => {
            return vec![KeyedView::new(
                "record-reading",
                controls::secondary("Reading…"),
            )];
        }
        Some(Err(error)) => {
            return vec![KeyedView::new(
                "record-error",
                page_ui::read_failed(
                    format!("Task record not read: {error}"),
                    "Retry",
                    true,
                    retry.clone(),
                ),
            )];
        }
        Some(Ok(record)) => record,
    };
    let Some(newest) = &record.newest else {
        return vec![KeyedView::new(
            "record-none",
            controls::secondary("No task record for this run."),
        )];
    };
    let mut views: Vec<KeyedView> = Vec::new();
    match &newest.text {
        None => views.push(KeyedView::new(
            "text-none",
            controls::secondary("The record saved no task text."),
        )),
        Some(Err(error)) => views.push(KeyedView::new(
            "text-error",
            page_ui::read_failed(
                format!("Task text not read: {error}"),
                "Retry",
                true,
                retry.clone(),
            ),
        )),
        Some(Ok((text, more))) => {
            views.push(KeyedView::new(
                "text",
                controls::body(text.clone())
                    .text_wrapping(TextWrapping::Wrap)
                    .max_lines(12)
                    .is_text_selection_enabled(true),
            ));
            if *more {
                views.push(KeyedView::new(
                    "text-more",
                    controls::secondary(format!(
                        "Partial: the first {} KiB of the task text are shown.",
                        eliot_core::api::TASK_RECORD_TEXT_PAGE_BYTES / 1024
                    )),
                ));
            }
        }
    }
    // The record's coverage: what this Git revision holds.
    let manifest = &newest.manifest;
    let mut coverage = vec![eliot_core::count_words(
        manifest.corrections_retained as u64,
        "correction kept",
        "corrections kept",
    )];
    if manifest.corrections_omitted_at_least > 0 {
        coverage.push(format!(
            "at least {} left out",
            manifest.corrections_omitted_at_least
        ));
    }
    if manifest.correction_history_incomplete {
        coverage.push("correction history incomplete".to_owned());
    }
    if manifest.correction_history_unresolved {
        coverage.push("correction history unresolved".to_owned());
    }
    views.push(KeyedView::new(
        "corrections",
        page_ui::kv_text("Corrections", coverage.join(" · ")),
    ));
    if !manifest.sources.is_empty() {
        views.push(KeyedView::new(
            "sources",
            page_ui::kv_text(
                "Sources",
                manifest
                    .sources
                    .iter()
                    .map(|source| source.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
        ));
    }
    if let Some(unsaved) = manifest
        .references_without_saved_content
        .filter(|count| *count > 0)
    {
        views.push(KeyedView::new(
            "unsaved",
            page_ui::kv_text(
                "Not saved",
                eliot_core::count_words(unsaved as u64, "referenced file", "referenced files"),
            ),
        ));
    }
    if record.records > 1 || record.partial {
        views.push(KeyedView::new(
            "records",
            controls::secondary(if record.partial {
                format!(
                    "Partial: the newest of the first {} task records of this run is shown.",
                    record.records
                )
            } else {
                format!(
                    "The newest of {} task records of this run is shown.",
                    record.records
                )
            }),
        ));
    }
    views
}

/// Details › Work's active claims or why they were not read.
fn work_record_views(
    record: Option<&Result<super::pane_ui::WorkRecord, String>>,
    retry: &Callback<()>,
) -> Vec<KeyedView> {
    let record = match record {
        None => {
            return vec![KeyedView::new(
                "record-reading",
                controls::secondary("Reading…"),
            )];
        }
        Some(Err(error)) => {
            return vec![KeyedView::new(
                "record-error",
                page_ui::read_failed(
                    format!("Claims not read: {error}"),
                    "Retry",
                    true,
                    retry.clone(),
                ),
            )];
        }
        Some(Ok(record)) => record,
    };
    let mut views: Vec<KeyedView> = Vec::new();
    let mut failed: Vec<String> = Vec::new();
    match &record.claims {
        Err(error) => failed.push(format!("Claims not read: {error}")),
        // No claims: nothing to show (§11.3 hides what does not apply).
        Ok(claims) if claims.claims.is_empty() => {}
        Ok(claims) => views.push(KeyedView::new(
            "claims",
            page_ui::kv_text(
                "Claims",
                format!(
                    "{}{}",
                    claims
                        .claims
                        .iter()
                        .map(|claim| claim.glob.as_str())
                        .collect::<Vec<_>>()
                        .join(", "),
                    if claims.truncated { " (partial)" } else { "" }
                ),
            ),
        )),
    }
    // One Retry for what this read could not read.
    if !failed.is_empty() {
        views.push(KeyedView::new(
            "failed",
            page_ui::read_failed(failed.join(" "), "Retry", true, retry.clone()),
        ));
    }
    views
}

/// A monitor row as the menus, dialogs and conversation take it (the
/// sidebar's row when it is not listed there).
pub(super) fn row_agent(row: &MonitorRow) -> UiAgent {
    UiAgent {
        id: row.id.clone(),
        generation: row.generation,
        harness: row.harness.clone(),
        state: row.state,
        status_line: row.status_line.clone(),
        project_id: row.project.clone(),
        project_scope: row.project_scope.clone(),
        repo_common_dir: None,
        workspace: None,
        parent: row.parent.clone(),
        updated_at: 0,
        title: row.title.clone(),
        native_child: row.activity.is_some(),
        tokens: row.tokens,
        chat: row.chat,
        archived: false,
        pending: false,
        organization: None,
        tags: Vec::new(),
        organization_revision: None,
        model: row.model.clone(),
        work: row.work.clone().map(Box::new),
    }
}

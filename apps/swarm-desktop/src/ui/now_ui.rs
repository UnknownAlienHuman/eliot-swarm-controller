//! Now, the start page, and Finished: chats and Tasks in one list of work.
//! Now answers who works on what, what waits for the owner and what was
//! finished today; Finished goes back a week and holds the ended chats.
//! Tasks come from one `task.list` read on the fleet's own cadence, chats
//! from the loaded Agents and the owner's items from the Inbox read.

use std::cmp::Reverse;

use super::inbox_ui::Need;
use super::menu_ui::Target;
use super::*;
use eliot_core::api::{TaskControlResponse, TaskKind, TaskStatus, TaskStopRequest, TaskSummary};
use eliot_core::{AgentClass, AttemptRole};

/// How far back Finished goes.
const FINISHED_MS: i64 = 7 * 24 * 60 * 60 * 1000;
/// Finished rows on Now, and per page on Finished. The page scrolls as one, so
/// its lists build every row they get.
const FINISHED_ROWS: usize = 10;
const FINISHED_PAGE: usize = 50;

#[derive(Clone, Debug)]
pub(super) enum NowMsg {
    Loaded(Fallible<(Vec<TaskSummary>, config_client::StopReasons)>),
    /// Stop a Task at the revision shown.
    Stop(String, i64),
    Stopped(String, Box<MutationResult<TaskControlResponse>>),
    /// Open the page with all finished work.
    All,
    /// Show the next page of it.
    More,
    /// A control reported its own state, not a choice.
    Nothing,
}

#[derive(Default)]
pub(super) struct NowState {
    tasks: Option<Vec<TaskSummary>>,
    reasons: config_client::StopReasons,
    error: Option<String>,
    read: feed::Refresh,
    /// Tasks whose Stop was sent.
    stopping: HashSet<String>,
    /// Pages of finished work shown after the first.
    more: usize,
}

/// One line of work: a Task or a chat.
struct WorkRow {
    key: String,
    glyph: &'static str,
    title: String,
    /// "Astra writes code · 18 min".
    line: String,
    message: Option<String>,
    at: i64,
    /// Somebody works on it now (not: it waits for its turn).
    active: bool,
    open: Option<Message>,
    stop: Option<Message>,
    /// A chat's row menu.
    menu: Option<Target>,
}

/// A model in the word people use for it: "Astra", "Opus", "Spark".
pub(super) fn model_word(slug: &str) -> String {
    let short = crate::picker::model_short(slug);
    let mut words = short
        .split([' ', '-', '_', ':', '('])
        .filter(|word| word.starts_with(|c: char| c.is_ascii_alphabetic()));
    let first = words.next().unwrap_or(slug);
    crate::picker::provider_label(match first {
        "gpt" | "muse" => words.next().unwrap_or(first),
        _ => first,
    })
}

pub(super) fn who(harness: Option<&str>, model: Option<&str>) -> String {
    match (model, harness) {
        (Some(model), _) => model_word(model),
        (None, Some(harness)) => crate::picker::harness_label(harness).to_owned(),
        (None, None) => "An agent".to_owned(),
    }
}

/// A failed step in a few words, from what the page of the Task says.
fn failed_step(why: &str) -> &'static str {
    let why = why.to_lowercase();
    let has = |words: &[&str]| words.iter().any(|word| why.contains(word));
    if has(&["folder", "workspace", "worktree"])
        && has(&["missing", "absent", "not found", "not exist", "no longer"])
    {
        "Its folder is gone"
    } else if has(&["remaining checks"]) {
        "The checks could not run"
    } else if has(&["launch"]) {
        "Its agent could not start"
    } else {
        "Swarm could not finish a step"
    }
}

/// What happens on an unfinished Task: its icon, the words, since when and
/// whether somebody works on it now. `why` is the reason of a failed step.
fn task_step(task: &TaskSummary, why: &str) -> (&'static str, String, i64, bool) {
    use controls::glyph;
    let work = task.work.as_ref();
    let who = who(
        work.and_then(|work| work.harness.as_deref()),
        work.and_then(|work| work.model.as_deref()),
    );
    let changed = work.map_or(0, |work| work.changed_at_ms);
    if let Some(work) = work.filter(|work| work.running) {
        let (icon, does) = match work.role {
            Some(AttemptRole::Reviewer) => (glyph::REVIEW, "reviews"),
            Some(AttemptRole::Manager) => (glyph::CHECKLIST, "plans the work"),
            Some(AttemptRole::Analyst) => (glyph::SEARCH, "looks for what went wrong"),
            _ if task.kind == TaskKind::Report => (glyph::EDIT, "writes a report"),
            _ => (glyph::EDIT, "writes code"),
        };
        let since = work.started_at_ms.unwrap_or(changed);
        return (icon, format!("{who} {does}"), since, true);
    }
    let (icon, words, active) = match (task.status, task.held_reason.as_deref()) {
        (TaskStatus::Checking, _) => (glyph::CHECKLIST, "Checks run", true),
        (TaskStatus::Queued | TaskStatus::Integrating, _) => {
            (glyph::MERGE, "Merging into main", true)
        }
        (TaskStatus::Review, _) => (glyph::REVIEW, "Waits for a reviewer", false),
        (_, Some("children")) => (glyph::HOLD, "Waits for its parts", false),
        (_, Some("blocked:dependency" | "dependency" | "gate:dependency")) => {
            (glyph::HOLD, "Waits for another task", false)
        }
        (_, Some("blocked:owner_stop")) => (glyph::HOLD, "Stopped by you", false),
        (_, Some("provider")) => (glyph::HOLD, "Waits for the model's limit", false),
        (TaskStatus::Held, Some(why)) if why.starts_with("gate:") => {
            (glyph::HOLD, "Waits for approval", false)
        }
        (TaskStatus::Held, Some(why)) if why.starts_with("integration") => {
            (glyph::HOLD, "Waits to be merged", false)
        }
        (_, Some("review_independent_route")) => (glyph::REVIEW, "No model can review it", false),
        (_, Some("blocked:input")) => (glyph::HOLD, "Waits for your answer", false),
        (_, Some("blocked:unclear")) => (glyph::HOLD, "The task is not clear enough", false),
        (_, Some("blocked:access" | "blocked:permission")) => {
            (glyph::HOLD, "A permission is missing", false)
        }
        (_, Some("blocked:cant")) => (glyph::HOLD, "Its agent could not do it", false),
        (_, Some("blocked:route_missing" | "blocked:route_qualification")) => {
            (glyph::HOLD, "No model is set for it", false)
        }
        (_, Some("analysis")) => (
            glyph::SEARCH,
            "Waits for a model to find what is wrong",
            false,
        ),
        (_, Some("cyber_policy" | "cyber_policy_route")) => {
            (glyph::HOLD, "The model refused the work", false)
        }
        (TaskStatus::Held, Some("infra")) => (glyph::HOLD, failed_step(why), false),
        (TaskStatus::Held, _) => (glyph::HOLD, "Cannot go on", false),
        _ => (glyph::SCHEDULE, "Waits for its turn", false),
    };
    (icon, words.to_owned(), changed, active)
}

impl DesktopApp {
    /// Read the unfinished Tasks and those finished in the last week.
    pub(super) fn read_work(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        if !self.now.read.begin() {
            return;
        }
        let since = crate::handoff::now_ms() - FINISHED_MS;
        let known = self.now.reasons.clone();
        self.spawn_read(context, move || {
            let read = client::block_on(async {
                let tasks = config_client::current_tasks(&data_dir, since).await?;
                let reasons = config_client::stop_reasons(&data_dir, &tasks, known).await;
                Ok::<_, eliot_core::Error>((tasks, reasons))
            });
            ShellMsg::Now(NowMsg::Loaded(read.map_err(|error| error.user_message())))
        });
    }

    pub(super) fn now_update(&mut self, msg: NowMsg, context: &ComponentContext<Self>) {
        match msg {
            NowMsg::Loaded(read) => {
                let again = self.now.read.finish();
                match read {
                    Ok((tasks, reasons)) => {
                        self.now.reasons = reasons;
                        self.now.stopping.retain(|id| {
                            tasks.iter().any(|task| {
                                task.task_id == *id && task.work.as_ref().is_some_and(|w| w.running)
                            })
                        });
                        self.now.tasks = Some(tasks);
                        self.now.error = None;
                    }
                    Err(error) => self.now.error = Some(error),
                }
                if again {
                    self.read_work(context);
                }
            }
            NowMsg::Stop(task_id, expected_rev) => {
                let Ok(data_dir) = self.data_dir.clone() else {
                    return;
                };
                if !self.now.stopping.insert(task_id.clone()) {
                    return;
                }
                let request = TaskStopRequest {
                    id: client::new_mutation_id(),
                    task_id: task_id.clone(),
                    expected_rev,
                    reason: "Stopped by the owner in the window".to_owned(),
                };
                let _task = context.spawn_background(move |_| {
                    let reply = client::block_on(client::call(&data_dir, &request));
                    Message::Shell(ShellMsg::Now(NowMsg::Stopped(task_id, Box::new(reply))))
                });
            }
            NowMsg::Stopped(task_id, reply) => {
                if let Err(error) = *reply {
                    self.now.stopping.remove(&task_id);
                    self.now.error = Some(format!("Not stopped: {}", error.user_message()));
                }
                self.read_work(context);
            }
            NowMsg::All => self.open_place(page_ui::Place::Finished, context),
            NowMsg::More => self.now.more += 1,
            NowMsg::Nothing => {}
        }
    }

    /// A project where something runs; one that publishes its work stays
    /// for the week after.
    pub(super) fn has_work(&self, project: &str, publishes: bool) -> bool {
        let tasks = &mut self.now.tasks.iter().flatten();
        let ended =
            |task: &TaskSummary| matches!(task.status, TaskStatus::Done | TaskStatus::Cancelled);
        tasks.any(|task| task.project_id == project && (publishes || !ended(task)))
            || self
                .nav
                .agents
                .iter()
                .any(|agent| agent.running() && agent.organization.as_deref() == Some(project))
    }

    /// A Task's title, when the last read holds it.
    pub(super) fn task_title(&self, id: &str) -> Option<&str> {
        self.now
            .tasks
            .iter()
            .flatten()
            .find(|task| task.task_id == id)?
            .title
            .as_deref()
    }

    /// The title of the Task whose branch this is.
    pub(super) fn branch_task(&self, branch: &str) -> Option<&str> {
        self.task_title(crate::worktrees::task_of(branch)?)
    }

    pub(super) fn task_work(&self, id: &str) -> Option<eliot_core::api::TaskWork> {
        let tasks = &mut self.now.tasks.iter().flatten();
        tasks.find(|task| task.task_id == id)?.work.clone()
    }

    /// A Task's icon and its state in one line: "Gemini reviews · 4 min".
    pub(super) fn task_line(&self, task: &TaskSummary, now: i64) -> (&'static str, String) {
        let row = self.task_row(task, now);
        (row.glyph, row.line)
    }

    fn task_row(&self, task: &TaskSummary, now: i64) -> WorkRow {
        let finished = matches!(task.status, TaskStatus::Done | TaskStatus::Cancelled);
        let stopping = self.now.stopping.contains(&task.task_id);
        let (glyph, words, at, active) = if finished {
            let at = task.work.as_ref().map_or(0, |work| work.changed_at_ms);
            if task.status == TaskStatus::Done {
                (controls::glyph::CHECK, "Done".to_owned(), at, false)
            } else {
                (controls::glyph::CLOSE, "Discarded".to_owned(), at, false)
            }
        } else {
            let why = self.now.reasons.get(&task.task_id);
            task_step(task, why.map_or("", |(_, why)| why))
        };
        let line = if finished {
            format!("{words} · {}", usage_ui::clock(at, now))
        } else if stopping {
            "Stopping".to_owned()
        } else {
            format!("{words} · {}", monitor::elapsed_label(now - at))
        };
        WorkRow {
            key: format!("task:{}", task.task_id),
            glyph,
            title: task.title.clone().unwrap_or_else(|| "Task".to_owned()),
            line,
            message: task.work.as_ref().and_then(|work| work.message.clone()),
            at,
            active,
            open: Some(Message::Shell(ShellMsg::Task(task_ui::TaskMsg::Open(
                task.task_id.clone(),
            )))),
            stop: (active && !stopping).then(|| {
                Message::Shell(ShellMsg::Now(NowMsg::Stop(task.task_id.clone(), task.rev)))
            }),
            menu: None,
        }
    }

    fn chat_row(&self, agent: &UiAgent, now: i64) -> WorkRow {
        use controls::glyph;
        let who = who(Some(&agent.harness), agent.model.as_deref());
        let class = eliot_core::agent_verdict(agent.state, None).class;
        let active = agent.running();
        let (glyph, words) = match class {
            AgentClass::Waiting => (glyph::CHAT, format!("{who} waits for your answer")),
            _ if active => (glyph::CHAT, format!("{who} answers")),
            AgentClass::Failed | AgentClass::Lost | AgentClass::Unknown => {
                (glyph::CHAT, format!("{who} stopped with an error"))
            }
            _ if agent.unanswered => (glyph::WARNING, format!("{who} could not answer")),
            _ => (glyph::CHAT, format!("Chat with {who}")),
        };
        let when = if active || class == AgentClass::Waiting {
            monitor::elapsed_label(now - agent.updated_at)
        } else {
            usage_ui::clock(agent.updated_at, now)
        };
        WorkRow {
            key: format!("agent:{}", agent.id),
            glyph,
            title: self.agent_label(agent),
            line: format!("{words} · {when}"),
            message: agent
                .status_line
                .clone()
                .filter(|_| active || agent.unanswered),
            at: agent.updated_at,
            active,
            open: Some(Message::Shell(ShellMsg::AgentOpened(agent.clone()))),
            stop: (active
                && self.stop_button(&agent.id, agent.generation)
                    == Some(monitor_view::StopButton::Ready))
            .then(|| {
                Message::Monitor(MonitorMsg::StopRequested(
                    agent.id.clone(),
                    agent.generation,
                ))
            }),
            menu: Some(Target::Agent(agent.clone())),
        }
    }

    fn chats(&self) -> impl Iterator<Item = &UiAgent> {
        self.nav
            .agents
            .iter()
            .filter(|agent| !agent.native_child && agent.parent.is_none() && agent.task.is_none())
    }

    /// What is in work: first what somebody works on, then what waits for
    /// its turn, the longest first. What waits for the owner is a [`Need`].
    fn working(&self, needs: &[Need], now: i64) -> Vec<WorkRow> {
        let tasks = self
            .now
            .tasks
            .iter()
            .flatten()
            .filter(|task| !matches!(task.status, TaskStatus::Done | TaskStatus::Cancelled))
            .filter(|task| {
                !needs
                    .iter()
                    .any(|need| need.task.as_deref() == Some(task.task_id.as_str()))
            })
            .map(|task| self.task_row(task, now));
        let chats = self
            .nav
            .agents
            .iter()
            .filter(|agent| agent.running() && !agent.native_child && agent.task.is_none())
            .map(|agent| self.chat_row(agent, now));
        let mut rows: Vec<WorkRow> = tasks.chain(chats).collect();
        rows.sort_by_key(|row| (!row.active, row.at));
        // Starts that wait for their turn, each of them.
        rows.extend(
            self.sections_now(&self.checkouts())
                .iter()
                .flat_map(|section| section.waits.iter())
                .map(|(id, why)| WorkRow {
                    key: format!("wait:{id}"),
                    glyph: controls::glyph::SCHEDULE,
                    title: "Queued launch".to_owned(),
                    line: why.clone(),
                    message: None,
                    at: now,
                    active: false,
                    open: None,
                    stop: None,
                    menu: None,
                }),
        );
        rows
    }

    /// Finished Tasks and ended chats since `since`, the newest first.
    fn finished(&self, since: i64, now: i64) -> Vec<WorkRow> {
        let tasks = self
            .now
            .tasks
            .iter()
            .flatten()
            .filter(|task| matches!(task.status, TaskStatus::Done | TaskStatus::Cancelled))
            .map(|task| self.task_row(task, now));
        let chats = self
            .chats()
            .filter(|agent| !agent.running() && agent.state != eliot_core::AgentState::Waiting)
            .map(|agent| self.chat_row(agent, now));
        let mut rows: Vec<WorkRow> = tasks.chain(chats).filter(|row| row.at >= since).collect();
        rows.sort_by_key(|row| Reverse(row.at));
        rows
    }

    /// How many work now and how many items wait, for the navigation.
    pub(super) fn now_counts(&self) -> (usize, usize) {
        let needs = self.needs();
        let working = self.working(&needs, crate::handoff::now_ms());
        (working.iter().filter(|row| row.active).count(), needs.len())
    }

    pub(super) fn now_view(&self, context: &mut ViewContext<Self>) -> View {
        let now = crate::handoff::now_ms();
        let needs = self.needs();
        let mut items = vec![KeyedView::new("title", page_ui::title("Now"))];
        items.extend(self.now_error());
        if self.now.tasks.is_none() && self.now.error.is_none() {
            items.push(KeyedView::new(
                "reading",
                ProgressBar::new().is_indeterminate(true),
            ));
        }
        let working = self.working(&needs, now);
        let active = working.iter().filter(|row| row.active).count();
        items.push(group("In work", active));
        items.push(KeyedView::new(
            "working",
            work_list(
                working,
                match (&self.now.tasks, &self.now.error) {
                    (Some(_), _) => "Nobody works at the moment.",
                    (None, Some(_)) => "Not known: the tasks could not be read.",
                    (None, None) => "Reading…",
                },
                context,
            ),
        ));
        if !needs.is_empty() {
            items.push(group("Needs you", needs.len()));
            items.push(KeyedView::new("needs", needs_list(needs, context)));
        }
        let mut finished = self.finished(monitor::today_start_ms(), now);
        let total = finished.len();
        finished.truncate(FINISHED_ROWS);
        items.push(group("Finished today", total));
        items.push(KeyedView::new(
            "finished",
            work_list(finished, "Nothing finished yet today.", context),
        ));
        if total > FINISHED_ROWS {
            items.push(KeyedView::new(
                "all",
                HyperlinkButton::new()
                    .on_click(context.message(Message::Shell(ShellMsg::Now(NowMsg::All))))
                    .content("Show all"),
            ));
        }
        page_ui::page("Now", tokens::layout::READING_WIDTH, items)
    }

    pub(super) fn finished_view(&self, context: &mut ViewContext<Self>) -> View {
        let now = crate::handoff::now_ms();
        let today = monitor::today_start_ms();
        let archived = CheckBox::new()
            .is_checked(self.nav.show_archived)
            .on_is_checked_changed(crate::views::check_changes(
                context.callback(|_: bool| Message::Menu(MenuMsg::ArchivedToggled)),
            ))
            .content("Show archived");
        let actions: Vec<_> = bulk_ui::BULK_MENU
            .iter()
            .map(|action| menu_ui::Entry::item(*action))
            .collect();
        let clean = DropDownButton::new().content("Clean up").menu(Menu::new(
            menu_ui::menu_items(&actions),
            crate::views::menu_keys(context.callback(|key: String| {
                Message::Bulk(BulkMsg::Menu(menu_ui::Action::from_key(&key)))
            })),
        ));
        let mut items = vec![KeyedView::new(
            "title",
            page_ui::toolbar(
                page_ui::title("Finished"),
                vec![
                    KeyedView::new("archived", archived),
                    KeyedView::new("clean", clean),
                ],
            ),
        )];
        items.extend(self.now_error());
        let rows = self.finished(0, now);
        let shown = FINISHED_PAGE * (1 + self.now.more);
        let (total, new) = (
            rows.len(),
            rows.iter().filter(|row| row.at >= today).count(),
        );
        let (first, second): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .take(shown)
            .partition(|row| row.at >= today);
        for (name, count, rows) in [("Today", new, first), ("Earlier", total - new, second)] {
            if rows.is_empty() && count != 0 {
                continue;
            }
            items.push(group(name, count));
            items.push(KeyedView::new(
                name,
                work_list(rows, "Nothing here.", context),
            ));
        }
        if total > shown {
            items.push(KeyedView::new(
                "page",
                Button::new()
                    .on_click(context.message(Message::Shell(ShellMsg::Now(NowMsg::More))))
                    .content("Show more"),
            ));
        } else if self.nav.agents_next.is_some() {
            items.push(KeyedView::new(
                "more",
                Button::new()
                    .is_enabled(!self.nav.paging)
                    .on_click(context.message(Message::Shell(ShellMsg::MoreAgentsRequested)))
                    .content("Show older chats"),
            ));
        }
        page_ui::page("Finished", tokens::layout::READING_WIDTH, items)
    }

    fn now_error(&self) -> Option<KeyedView> {
        let error = self.now.error.as_ref()?;
        Some(KeyedView::new(
            "error",
            InfoBar::new()
                .is_open(true)
                .is_closable(false)
                .severity(InfoBarSeverity::Error)
                .title("The list of tasks is not up to date")
                .message(error),
        ))
    }
}

fn group(name: &str, count: usize) -> KeyedView {
    let words = if count == 0 {
        name.to_owned()
    } else {
        format!("{name} ({count})")
    };
    KeyedView::new(format!("group:{name}"), page_ui::group_heading(words))
}

/// A row: its icon, its text and its buttons.
pub(super) fn row(glyph: &str, text: Vec<KeyedView>, buttons: Vec<KeyedView>) -> Grid {
    Grid::new()
        .margin(Thickness::xy(0.0, tokens::spacing::SM))
        .columns([GridLength::Auto, GridLength::STAR, GridLength::Auto])
        .column_spacing(tokens::spacing::INSET)
        .children((
            FontIcon::new()
                .glyph(glyph)
                .font_size(tokens::icon::ROW)
                .vertical_alignment(VerticalAlignment::Center),
            StackPanel::new()
                .grid_column(1)
                .vertical_alignment(VerticalAlignment::Center)
                .keyed_children(text),
            StackPanel::new()
                .grid_column(2)
                .orientation(Orientation::Horizontal)
                .spacing(tokens::spacing::SM)
                .vertical_alignment(VerticalAlignment::Center)
                .keyed_children(buttons),
        ))
}

/// Why an item waits: an agent's own words can be long, the page of the
/// work shows them whole.
pub(super) fn need_sentence(words: &str) -> TextBlock {
    controls::body(words)
        .text_wrapping(TextWrapping::Wrap)
        .text_trimming(TextTrimming::CharacterEllipsis)
        .max_lines(3)
}

/// One trimmed line, whole in its tooltip.
fn one_line(key: &'static str, block: TextBlock, words: &str) -> KeyedView {
    KeyedView::new(
        key,
        block
            .text_trimming(TextTrimming::CharacterEllipsis)
            .tooltip(words),
    )
}

/// A list of rows: a press or Enter on one opens it, its own buttons stay
/// beside it.
fn list(rows: Vec<KeyedView>) -> View {
    StackPanel::new().keyed_children(rows).into()
}

fn list_row(name: String, open: Option<Callback<()>>, content: Grid, button: Option<View>) -> Grid {
    let row = controls::row(false)
        .is_enabled(open.is_some())
        .automation_name(name)
        .content(content);
    let row = match open {
        Some(open) => row.on_click(open),
        None => row,
    };
    Grid::new()
        .columns([GridLength::STAR, GridLength::Auto])
        .column_spacing(tokens::spacing::SM)
        .keyed_children(crate::views::slots([
            Some(row.into()),
            button.map(|button| {
                Border::new()
                    .grid_column(1)
                    .vertical_alignment(VerticalAlignment::Center)
                    .content(button)
                    .into()
            }),
        ]))
}

fn work_list(rows: Vec<WorkRow>, empty: &str, context: &mut ViewContext<DesktopApp>) -> View {
    if rows.is_empty() {
        return page_ui::quiet(empty);
    }
    let row_view = |work: WorkRow| {
        let mut text = vec![
            one_line(
                "title",
                controls::text(work.title.clone(), tokens::text::EMPHASIZED),
                &work.title,
            ),
            one_line("line", controls::body(work.line.clone()), &work.line),
        ];
        if let Some(message) = &work.message {
            text.push(one_line(
                "message",
                controls::secondary(message.clone()),
                message,
            ));
        }
        let stop = work.stop.map(|stop| {
            Button::new()
                .automation_name(format!("Stop {}", work.title))
                .on_click(context.message(stop))
                .content("Stop")
                .into()
        });
        let view = list_row(
            format!("{}, {}", work.title, work.line),
            work.open.map(|open| context.message(open)),
            row(work.glyph, text, Vec::new()),
            stop,
        );
        let view: View = match work.menu {
            Some(target) => Border::new()
                .automation_id(format!("{}{}", crate::elements::ROW_ID_PREFIX, work.key))
                .content(view)
                .on_pointer_pressed(context.callback(move |info: PointerEventInfo| {
                    Message::Menu(if info.is_right_button_pressed {
                        MenuMsg::Requested(target.clone(), info.window_x, info.window_y, false)
                    } else {
                        MenuMsg::Ignored
                    })
                }))
                .into(),
            None => view.into(),
        };
        KeyedView::new(work.key, view)
    };
    list(rows.into_iter().map(row_view).collect())
}

fn needs_list(needs: Vec<Need>, context: &mut ViewContext<DesktopApp>) -> View {
    let row_view = |need: Need| {
        let line = format!("Waits {}", monitor::elapsed_label(need.age_ms));
        let text = vec![
            one_line(
                "title",
                controls::text(need.title.clone(), tokens::text::EMPHASIZED),
                &need.title,
            ),
            KeyedView::new("sentence", need_sentence(&need.sentence)),
            KeyedView::new("age", controls::secondary(line)),
        ];
        let button = Button::new()
            .style(ButtonStyle::Accent)
            .is_enabled(!need.busy)
            .automation_name(format!("{}: {}", need.button, need.title))
            .on_click(context.message(need.message))
            .content(need.button);
        KeyedView::new(
            need.key,
            list_row(
                format!("{}. {}", need.title, need.sentence),
                Some(context.message(need.open)),
                row(controls::glyph::ATTENTION, text, Vec::new()),
                Some(button.into()),
            ),
        )
    };
    list(needs.into_iter().map(row_view).collect())
}

/// Words at both ends of one line.
pub(super) fn ends_line(start: TextBlock, end: TextBlock) -> View {
    Grid::new()
        .columns([GridLength::STAR, GridLength::Auto])
        .column_spacing(tokens::spacing::SM)
        .children((
            start.text_trimming(TextTrimming::CharacterEllipsis),
            end.grid_column(1),
        ))
        .into()
}

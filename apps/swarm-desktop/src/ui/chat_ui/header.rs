use super::*;
use menu_ui::Action;

impl DesktopApp {
    /// One "…" menu entry, bound to the Agent and generation it was built
    /// for: the row menu's action when the row menu offers it, else the
    /// header's own.
    pub(super) fn agent_menu(
        &mut self,
        action: Action,
        binding: MenuBinding,
        context: &ComponentContext<Self>,
    ) {
        let bound = BoundAction::agent_control(&binding.agent, binding.generation);
        if let Some(mut agent) = self.find_agent(&binding.agent).cloned() {
            agent.generation = binding.generation;
            let target = menu_ui::Target::Agent(agent);
            if menu_ui::offers(&self.menu_entries(&target), action) {
                self.menu_action(target, action, context);
                return;
            }
        }

        match action {
            Action::Details => self.show_details(&binding.agent, context),
            // No sidebar row to stop through: the same question, bound to
            // the generation the header shows.
            Action::Stop => {
                if let Some(agent) = self.header_agent(&binding) {
                    self.menu.confirm = Some((menu_ui::Target::Agent(agent), Action::Stop));
                }
            }
            Action::MoveUnder => {
                if let Some(agent) = self.header_agent(&binding) {
                    self.move_update(super::move_ui::MoveMsg::Open(agent), context);
                }
            }
            Action::Goal => {
                self.goal_update(super::goal_ui::GoalMsg::Open(binding.agent), context);
            }
            Action::Handoff => self.handoff_update(
                handoff_ui::HandoffMsg::Open {
                    agent: binding.agent,
                    generation: binding.generation,
                },
                context,
            ),
            Action::Resume => {
                let key = format!("resume:{}:{}", bound.agent, bound.generation);
                self.submit_watched(context, "Resume", key, move |data_dir, mutation_id| {
                    let mut request = CommandSubmitRequest::submit(
                        mutation_id,
                        Some(bound.agent.clone()),
                        "resume",
                        serde_json::json!({}),
                    );
                    request.expected_generation = Some(bound.generation);
                    client::block_on(client::call(data_dir, &request))
                });
            }
            Action::DetachObserver => {
                let key = format!("detach:{}:{}", bound.agent, bound.generation);
                self.submit_watched(context, "Detach", key, move |data_dir, mutation_id| {
                    let mut request = CommandSubmitRequest::submit(
                        mutation_id,
                        Some(bound.agent.clone()),
                        "detach",
                        serde_json::json!({}),
                    );
                    request.expected_generation = Some(bound.generation);
                    client::block_on(client::call(data_dir, &request))
                });
            }
            Action::ForceStop => {
                let title = self.agent_title(&binding.agent);
                self.chat.confirm_force = Some((bound, title));
            }
            Action::CopyBranch => {
                let branch = self
                    .chat
                    .detail
                    .as_ref()
                    .filter(|detail| {
                        detail.agent == binding.agent && detail.generation == binding.generation
                    })
                    .and_then(|detail| detail.branch.clone());
                match branch.map(|branch| (crate::clipboard::set_text(&branch), branch)) {
                    Some((Ok(()), branch)) => self.set_status(format!("Copied {branch}.")),
                    Some((Err(error), _)) => self.alert(format!("Copy failed: {error}")),
                    None => self.alert("This task has no branch."),
                }
            }
            _ => {}
        }
    }

    /// The open Agent as a row bound to the generation the header shows:
    /// its sidebar row, else built from its readback of that generation.
    fn header_agent(&self, binding: &MenuBinding) -> Option<UiAgent> {
        let mut agent = self.find_agent(&binding.agent).cloned().or_else(|| {
            self.chat
                .detail
                .as_ref()
                .filter(|detail| {
                    detail.agent == binding.agent && detail.generation == binding.generation
                })
                .map(|detail| UiAgent {
                    id: binding.agent.clone(),
                    generation: binding.generation,
                    harness: detail.harness.clone(),
                    state: detail.state,
                    status_line: None,
                    project_id: detail.project.clone(),
                    project_scope: detail.project_scope.clone(),
                    repo_common_dir: None,
                    workspace: detail.workspace.clone(),
                    parent: detail.parent.clone(),
                    updated_at: 0,
                    title: self.agent_title(&binding.agent),
                    native_child: detail.observe_only,
                    tokens: None,
                    chat: false,
                    archived: false,
                    pending: false,
                    organization: None,
                    tags: Vec::new(),
                    organization_revision: None,
                    model: detail.settings.effective_model.clone(),
                    work: None,
                })
        })?;
        agent.generation = binding.generation;
        Some(agent)
    }

    /// The header's "…" entries: the task menu of the open Agent
    /// ([`DesktopApp::task_entries`], brand book §7.4), bound to the
    /// generation the header shows, without Goal… (the header's own Goal
    /// button), and whether that menu offers Goal. Without a sidebar row
    /// only what the readback proves is offered: no placement, tags,
    /// archive or delete.
    fn header_menu(&self, agent: &str, detail: &UiDetail) -> (Vec<MenuItem>, bool) {
        let binding = MenuBinding {
            agent: agent.to_owned(),
            generation: detail.generation,
        };
        let entries = match self.find_agent(agent) {
            Some(row) => {
                let mut row = row.clone();
                row.generation = detail.generation;
                self.task_entries(&row, Some(detail))
            }
            None => self
                .header_agent(&binding)
                .map(|agent| {
                    self.task_entries(&agent, Some(detail))
                        .into_iter()
                        .filter(|entry| {
                            !matches!(
                                entry,
                                menu_ui::Entry::Item {
                                    action: Action::EditTags
                                        | Action::AttachMenu
                                        | Action::Detach
                                        | Action::Archive
                                        | Action::Unarchive
                                        | Action::Delete,
                                    ..
                                }
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
        };
        let goal = menu_ui::offers(&entries, Action::Goal);
        let entries: Vec<menu_ui::Entry> = entries
            .into_iter()
            .filter(|entry| {
                !matches!(
                    entry,
                    menu_ui::Entry::Item {
                        action: Action::Goal,
                        ..
                    }
                )
            })
            .collect();
        (menu_ui::menu_items(&entries), goal)
    }

    /// The conversation's header ([`Header`]): the window reads what it
    /// says (the title, project and branch, the state, the goal, the pane
    /// commands, the "…" entries); the header draws it, and a window render
    /// that changes none of it leaves the header as it is. Path, PID,
    /// generation and session id stay in Details.
    pub(super) fn header_view(&self, agent: &str, context: &mut ViewContext<Self>) -> View {
        let title = self.agent_title(agent);
        let detail = self.bound_detail().ok();
        // While its detail is read, the sidebar row's state stands in, so
        // opening a task never flashes "Unknown".
        let row = self.find_agent(agent);
        let state = detail
            .map(|detail| detail.state)
            .or(row.map(|row| row.state))
            .unwrap_or(eliot_core::AgentState::Unknown);
        let held = detail
            .and_then(|detail| detail.provider_hold.as_ref())
            .is_some_and(|hold| hold.state == eliot_core::ProviderHoldState::Held);
        // A hold shows on a task that is waiting for its provider; an
        // ended one says it ended. A busy agent keeps working through it.
        let verdict = eliot_core::agent_verdict(state, None);
        let shown = if held
            && matches!(
                state,
                eliot_core::AgentState::Idle
                    | eliot_core::AgentState::Waiting
                    | eliot_core::AgentState::Created
                    | eliot_core::AgentState::Starting
            ) {
            State::Hold
        } else {
            match verdict.class {
                eliot_core::AgentClass::Working => State::Working(verdict.label),
                eliot_core::AgentClass::Waiting => State::Waiting(verdict.label),
                eliot_core::AgentClass::Ready => State::Idle(verdict.label),
                eliot_core::AgentClass::Stopped => State::Stopped(verdict.label),
                eliot_core::AgentClass::Failed
                | eliot_core::AgentClass::Lost
                | eliot_core::AgentClass::Unknown => State::Failed(verdict.label),
            }
        };
        // Project · branch under the title.
        let workspace = detail
            .and_then(|detail| detail.workspace.clone())
            .or_else(|| row.and_then(|row| row.workspace.clone()))
            .unwrap_or_default();
        // The project's name (its registration), else the folder's.
        let project = detail
            .map(|detail| detail.project.as_str())
            .or(row.map(|row| row.project_id.as_str()))
            .and_then(|id| self.nav.projects.iter().find(|project| project.id == id));
        let place = match project {
            Some(project) => self.project_label(project),
            None => self.place_title(&workspace),
        };
        let subtitle = match detail.and_then(|detail| detail.branch.as_deref()) {
            Some(branch) => format!("{place} \u{b7} {branch}"),
            None => place,
        };
        let goal_read = self.shown_goal(agent);
        // A blocked Goal's audit cycles (A10): the last cycle of its
        // `owner.inbox` item's history, of the project policy's
        // `budget.max_audits`.
        let audit = self
            .chat
            .decisions
            .as_ref()
            .filter(|(read, _, _)| read.agent == agent && self.decision_target_is_current(read))
            .and_then(|(_, items, _)| {
                items.iter().find(|item| {
                    item.kind == eliot_core::api::OwnerInboxKind::BlockedGoal
                        && item.subject.split(':').next() == Some(agent)
                })
            })
            .and_then(|item| item.audit_history.as_deref())
            .and_then(|history| history.iter().map(|entry| entry.cycle).max())
            .zip(detail.map(|detail| self.settings.max_audits_of(&detail.project)));
        let goal = goal_read.flatten().and_then(|goal| goal_words(goal, audit));
        // With no goal set, the first message is the objective (brand book
        // §9.1; `default_goal_objective`, A11), shown on the Goal button.
        let objective = goal_read
            .filter(Option::is_none)
            .and(detail)
            .and_then(|detail| detail.default_goal_objective.as_deref())
            .and_then(crate::nav::title);
        // Unknown until a read succeeds: shown as unknown, never as "no goal".
        let goal_unknown = goal_read.is_none().then(|| {
            if self.shown_goal_error(agent).is_some() {
                GoalUnknown::Failed
            } else {
                GoalUnknown::NotRead
            }
        });
        let changes = row
            .and_then(|row| row.work.as_deref())
            .and_then(|work| work.insertions.zip(work.deletions));
        let workers = self
            .nav
            .agents
            .iter()
            .filter(|kid| kid.parent.as_deref() == Some(agent) && !kid.archived)
            .count();
        // Without the detail, whether the task offers Goal is unknown too:
        // the button shows, and its dialog reads the goal itself.
        let (menu, goal_offered) = match detail.map(|detail| self.header_menu(agent, detail)) {
            Some((menu, offered)) => (Some(menu), offered),
            None => (None, true),
        };
        let running = detail
            .is_some_and(|detail| detail.active_turn.is_some() && !detail.observe_only)
            || (detail.is_none() && state == eliot_core::AgentState::Busy);
        View::component::<Header>(HeaderInput {
            title,
            subtitle,
            state: shown,
            goal,
            objective,
            goal_offered,
            goal_unknown,
            changes,
            workers,
            open: if self.panel_shown() {
                self.panel
            } else {
                Panel::Closed
            },
            menu,
            compact: self.narrow_main(),
            running,
            send: context.forward(),
        })
    }

    /// The Force stop question above the composer, bound to the Agent and
    /// generation of its menu click. In the window (not a ContentDialog),
    /// so it always takes the window's theme.
    pub(super) fn force_stop_banner(
        &self,
        bound: &BoundAction,
        title: &str,
        context: &mut ViewContext<Self>,
    ) -> View {
        Border::new()
            .grid_row(4)
            .column(tokens::layout::READING_WIDTH, tokens::spacing::SM, 0.0)
            .background(ThemeBrush::SystemCriticalBackground)
            .corner_radius(tokens::radius::CONTAINER)
            .padding(Thickness::uniform(tokens::spacing::MD))
            .content(
                Grid::new()
                    .columns([GridLength::STAR, GridLength::Auto])
                    .column_spacing(tokens::spacing::MD)
                    .children((
                        StackPanel::new()
                            .spacing(tokens::spacing::XS)
                            .vertical_alignment(VerticalAlignment::Center)
                            .children((
                                // Wraps as a dialog's title does.
                                controls::section_title(format!("Force stop {title}?"))
                                    .foreground(ThemeBrush::SystemCritical)
                                    .text_wrapping(TextWrapping::Wrap),
                                controls::text(
                                    format!(
                                        "Ends Agent {} run {} at once; a running turn is cut off.",
                                        bound.agent, bound.generation
                                    ),
                                    tokens::text::CAPTION,
                                )
                                .foreground(ThemeBrush::SystemCritical)
                                .text_wrapping(TextWrapping::Wrap),
                            )),
                        StackPanel::new()
                            .grid_column(1)
                            .orientation(Orientation::Horizontal)
                            .spacing(tokens::spacing::SM)
                            .vertical_alignment(VerticalAlignment::Center)
                            .children((
                                controls::destructive()
                                    .automation_name("Cancel force stop")
                                    .on_click(
                                        context.message(Message::Chat(ChatMsg::ForceStopAnswered(
                                            false,
                                        ))),
                                    )
                                    .content(controls::label("Cancel")),
                                controls::destructive()
                                    .is_enabled(!self.submitting())
                                    .automation_name(format!(
                                        "Force stop {} run {}",
                                        bound.agent, bound.generation
                                    ))
                                    .on_click(
                                        context.message(Message::Chat(ChatMsg::ForceStopAnswered(
                                            true,
                                        ))),
                                    )
                                    .content(controls::label("Force stop")),
                            )),
                    )),
            )
            .into()
    }
}

/// The Goal button's words for a set goal ("Goal · round 2 of 3", "Goal
/// blocked", "Goal · audit 1 of 2" for a blocked goal with audit cycles:
/// the last cycle and the policy's limit); none for a cleared goal (the
/// button then says "Goal").
fn goal_words(goal: &eliot_core::api::GoalView, audit: Option<(u8, i64)>) -> Option<String> {
    use eliot_core::api::GoalStatus;
    let rounds = goal.counters.rounds;
    Some(match goal.status {
        GoalStatus::Cleared => return None,
        GoalStatus::Completed => "Goal met".to_owned(),
        GoalStatus::Blocked => match audit {
            Some((cycle, max)) => format!("Goal \u{b7} audit {cycle} of {max}"),
            None => "Goal blocked".to_owned(),
        },
        GoalStatus::Paused => "Goal paused".to_owned(),
        GoalStatus::Active => match goal.definition.max_rounds {
            _ if rounds <= 0 => "Goal \u{b7} active".to_owned(),
            Some(max) => format!("Goal \u{b7} round {rounds} of {max}"),
            None => format!("Goal \u{b7} round {rounds}"),
        },
    })
}

/// Why the header does not know the task's goal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum GoalUnknown {
    /// No read has answered yet (the detail is still read, or it failed).
    NotRead,
    /// The last read failed.
    Failed,
}

/// The header's readable state (§4.2): a static mark and its words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum State {
    Working(&'static str),
    Waiting(&'static str),
    Hold,
    Idle(&'static str),
    Stopped(&'static str),
    Failed(&'static str),
}

impl State {
    fn word(self) -> &'static str {
        match self {
            Self::Working(word)
            | Self::Waiting(word)
            | Self::Idle(word)
            | Self::Stopped(word)
            | Self::Failed(word) => word,
            Self::Hold => "Provider hold",
        }
    }

    /// The mark: the sidebar row's static mark in its slot (the hold icon
    /// for a hold); none for an idle or stopped task, whose word says it.
    fn mark(self) -> Option<View> {
        use controls::RowMark;
        let word = self.word();
        match self {
            Self::Working(_) => Some(controls::row_mark(RowMark::Working, word)),
            Self::Waiting(_) => Some(controls::row_mark(RowMark::Waiting, word)),
            Self::Failed(_) => Some(controls::row_mark(RowMark::Failed, word)),
            Self::Hold => Some(controls::icon(controls::glyph::HOLD)),
            Self::Idle(_) | Self::Stopped(_) => None,
        }
    }
}

/// What the conversation's header shows, read by the window
/// ([`DesktopApp::header_view`]).
#[derive(Clone, PartialEq)]
pub(super) struct HeaderInput {
    title: String,
    /// "project · branch".
    subtitle: String,
    state: State,
    /// The goal's words, when the Agent has a goal.
    goal: Option<String>,
    /// With no goal set, the first message as the objective (its first
    /// line).
    objective: Option<String>,
    /// The task menu offers Goal, or its detail is not read: the Goal
    /// button shows (it also shows while a goal exists).
    goal_offered: bool,
    /// The goal's state is not known yet: the button says so, and its
    /// dialog reads the goal or says why it could not.
    goal_unknown: Option<GoalUnknown>,
    /// The worktree's `+N −M`, when read.
    changes: Option<(u64, u64)>,
    /// The task's workers.
    workers: usize,
    /// The right pane's open tab (`Closed`: no pane).
    open: Panel,
    /// The task's "…" entries; `None` while the detail is read.
    menu: Option<Vec<MenuItem>>,
    /// The main area is at its narrowest: Agents and Details move into
    /// More, so the title keeps its room.
    compact: bool,
    /// A turn runs: the progress bar under the header.
    running: bool,
    send: Callback<Message>,
}

/// The header (`ConversationHeader`, §9.1), as its own component. Left, in
/// the star cell: the title (trimmed with "…") over one line of project ·
/// branch and the state (in a narrow main area the title spans the header
/// and the commands sit beside that line). Right: Goal, Changes, Agents,
/// Details and More,
/// stock buttons of one height. Goal opens the Goal dialog and says the
/// goal's state when there is one ("Goal · round 1 of 4", "Goal met"). The
/// pane commands are toggle buttons, pressed while their panel is open
/// (pressing the pressed one closes it); when the main area is at its
/// narrowest, Agents and Details are More's first entries unless their
/// panel is open, and Terminal is in More unless its panel is open. Each
/// command's tooltip says what it does, with its shortcut. Under it the
/// progress bar while a turn runs: the header's one activity indicator.
pub(super) struct Header {
    send: Callback<Message>,
}

/// More's entries that open a panel not in the bar, before the task's own
/// actions.
const OPEN_AGENTS: &str = "pane:agents";
const OPEN_DETAILS: &str = "pane:details";
const OPEN_TERMINAL: &str = "pane:terminal";

impl Component for Header {
    type Input = HeaderInput;
    type Message = Message;

    fn create(input: &HeaderInput, _context: &ComponentContext<Self>) -> Self {
        Self {
            send: input.send.clone(),
        }
    }

    fn input_changed(&mut self, input: &HeaderInput, _context: &ComponentContext<Self>) {
        self.send = input.send.clone();
    }

    fn update(&mut self, message: Message, _context: &ComponentContext<Self>) {
        self.send.call(message);
    }

    fn view(&self, input: &HeaderInput, context: &mut ViewContext<Self>) -> View {
        // A pane command: pressed while its panel is open; unpressing it
        // closes the pane, pressing it opens that panel.
        let toggle = |panel: Panel, words: String, context: &mut ViewContext<Self>| -> View {
            let checked = input.open == panel;
            controls::bar_toggle(checked)
                .automation_name(if checked {
                    format!("{words} (open)")
                } else {
                    words.clone()
                })
                .on_is_checked_changed(crate::views::check_changes(context.callback(
                    move |on: bool| {
                        Message::Shell(ShellMsg::PanelToggled(if on {
                            panel
                        } else {
                            Panel::Closed
                        }))
                    },
                )))
                .content(controls::label(&words))
                .tooltip(panel.tooltip(checked))
        };
        // Goal: always where the owner looks first; its words are the
        // goal's state once one is set.
        let goal: Option<View> = (input.goal_offered || input.goal.is_some()).then(|| {
            // An unknown state is said on the button itself, not only in
            // its name (§4.2: never hidden, never colour alone).
            let (words, tooltip) = match (&input.goal, input.goal_unknown) {
                (Some(goal), _) => (
                    goal.clone(),
                    "Edit, pause or clear this task's goal".to_owned(),
                ),
                (None, Some(GoalUnknown::NotRead)) => (
                    "Goal · not read yet".to_owned(),
                    "This task's goal is not read yet: open Goal to read it".to_owned(),
                ),
                (None, Some(GoalUnknown::Failed)) => (
                    "Goal · not readable".to_owned(),
                    "This task's goal could not be read: open Goal to try again".to_owned(),
                ),
                (None, None) => (
                    "Goal".to_owned(),
                    match &input.objective {
                        // Brand book §9.1: the first message serves as the goal.
                        Some(objective) => {
                            format!("No goal set: the first message is the objective: {objective}")
                        }
                        None => "View this conversation's retained goal".to_owned(),
                    },
                ),
            };
            // The objective is part of the name: a reader hears it too.
            let name = match (&input.goal, input.goal_unknown, &input.objective) {
                (None, None, Some(_)) => format!("{words}. {tooltip}"),
                _ => words.clone(),
            };
            controls::bar_button(false)
                .automation_name(name)
                .on_click(context.message(Message::Chat(ChatMsg::AgentMenu(Action::Goal))))
                .content(controls::command_content(
                    controls::glyph::GOAL,
                    &words,
                    false,
                ))
                .tooltip(tooltip)
        });
        let changes = toggle(
            Panel::Changes,
            match input.changes {
                Some((add, del)) => format!("Changes +{add} \u{2212}{del}"),
                None => "Changes".to_owned(),
            },
            context,
        );
        let agents_words = if input.workers > 0 {
            format!("Agents {}", input.workers)
        } else {
            "Agents".to_owned()
        };
        // A secondary pane command sits in the bar while its panel is open
        // (pressed, so unpressing it closes the pane) and in More otherwise:
        // Agents and Details when the bar is compact, Terminal always.
        let in_bar = |panel: Panel| -> bool {
            input.open == panel || (!input.compact && panel != Panel::Terminal)
        };
        let mut items: Vec<MenuItem> = Vec::new();
        if !in_bar(Panel::Agents) {
            items.push(MenuItem::item(
                OPEN_AGENTS,
                Panel::Agents.with_shortcut(&agents_words),
            ));
        }
        if !in_bar(Panel::Details) {
            items.push(MenuItem::item(
                OPEN_DETAILS,
                Panel::Details.with_shortcut(Panel::Details.label()),
            ));
        }
        if !in_bar(Panel::Terminal) {
            items.push(MenuItem::item(
                OPEN_TERMINAL,
                Panel::Terminal.with_shortcut(Panel::Terminal.label()),
            ));
        }
        if let Some(menu) = &input.menu {
            items.push(MenuItem::separator("actions"));
            items.extend(menu.iter().cloned());
        }
        let more: View = controls::bar_button(false)
            .automation_name("More task actions")
            .content(controls::icon(controls::glyph::MORE))
            .menu(Menu::new(
                items,
                // Capture-free, so the callback keeps one identity across
                // renders: Reactor re-sends a menu whose callback changed,
                // replacing the native MenuFlyout and dropping a click on
                // the open one.
                crate::views::menu_keys(context.callback(|key: String| {
                    match key.as_str() {
                        OPEN_AGENTS => Message::Shell(ShellMsg::PanelToggled(Panel::Agents)),
                        OPEN_DETAILS => Message::Shell(ShellMsg::PanelToggled(Panel::Details)),
                        OPEN_TERMINAL => Message::Shell(ShellMsg::PanelToggled(Panel::Terminal)),
                        key => Action::from_key(key)
                            .map_or(Message::Menu(menu_ui::MenuMsg::Ignored), |action| {
                                Message::Chat(ChatMsg::AgentMenu(action))
                            }),
                    }
                })),
            ))
            .tooltip("More task actions");
        let mut commands: Vec<KeyedView> = goal
            .map(|goal| KeyedView::new("goal", goal))
            .into_iter()
            .collect();
        commands.push(KeyedView::new("changes", changes));
        if in_bar(Panel::Agents) {
            commands.push(KeyedView::new(
                "agents",
                toggle(Panel::Agents, agents_words, context),
            ));
        }
        if in_bar(Panel::Details) {
            commands.push(KeyedView::new(
                "details",
                toggle(Panel::Details, Panel::Details.label().to_owned(), context),
            ));
        }
        if in_bar(Panel::Terminal) {
            commands.push(KeyedView::new(
                "terminal",
                toggle(Panel::Terminal, Panel::Terminal.label().to_owned(), context),
            ));
        }
        commands.push(KeyedView::new("more", more));
        // The line under the title: project · branch (it trims first) and
        // the state, in one type size on one baseline.
        let state: View = StackPanel::new()
            .orientation(Orientation::Horizontal)
            .spacing(tokens::spacing::XS)
            .vertical_alignment(VerticalAlignment::Center)
            .automation_name(input.state.word())
            .keyed_children(crate::views::slots([
                input.state.mark(),
                Some(
                    controls::secondary(input.state.word())
                        .vertical_alignment(VerticalAlignment::Center)
                        .into(),
                ),
            ]))
            .into();
        let line = Grid::new()
            .columns([GridLength::STAR, GridLength::Auto])
            .column_spacing(tokens::spacing::MD)
            .horizontal_alignment(HorizontalAlignment::Left)
            .children((
                controls::secondary(input.subtitle.clone())
                    .vertical_alignment(VerticalAlignment::Center)
                    .text_trimming(TextTrimming::CharacterEllipsis),
                Border::new().grid_column(1).content(state),
            ));
        let bar = Border::new()
            .min_height(tokens::height::HEADER)
            .border_brush(ThemeBrush::CardStroke)
            .border_thickness(Thickness::new(0.0, 0.0, 0.0, tokens::layout::HAIRLINE))
            .padding(Thickness::xy(tokens::spacing::MD, tokens::spacing::XS))
            .content(
                // The title over its line, the commands beside both; in a
                // narrow main area the title takes the whole width and the
                // commands sit beside the line, so the title is not cut to
                // a word.
                Grid::new()
                    .rows([GridLength::Auto, GridLength::Auto])
                    .columns([GridLength::STAR, GridLength::Auto])
                    .column_spacing(tokens::spacing::MD)
                    .row_spacing(if input.compact {
                        tokens::spacing::XS
                    } else {
                        0.0
                    })
                    .vertical_alignment(VerticalAlignment::Center)
                    .children((
                        controls::text(input.title.clone(), tokens::text::HEADER)
                            .grid_column_span(if input.compact { 2 } else { 1 })
                            .automation_heading_level(AutomationHeadingLevel::Level2)
                            .text_trimming(TextTrimming::CharacterEllipsis)
                            .is_text_selection_enabled(true),
                        line.grid_row(1)
                            .vertical_alignment(VerticalAlignment::Center),
                        StackPanel::new()
                            .grid_column(1)
                            .grid_row(if input.compact { 1 } else { 0 })
                            .grid_row_span(if input.compact { 1 } else { 2 })
                            .orientation(Orientation::Horizontal)
                            .spacing(tokens::spacing::XS)
                            .vertical_alignment(VerticalAlignment::Center)
                            .keyed_children(commands),
                    )),
            );
        // WinUI's indeterminate progress bar under the header while a turn
        // runs.
        let wave: Option<View> = if input.running {
            Some(
                Border::new()
                    .padding(Thickness::xy(tokens::spacing::MD, 0.0))
                    .content(
                        ProgressBar::new()
                            .is_indeterminate(true)
                            .automation_name("Turn running")
                            .horizontal_alignment(HorizontalAlignment::Stretch),
                    )
                    .into(),
            )
        } else {
            None
        };
        StackPanel::new()
            .grid_row(0)
            .keyed_children(crate::views::slots([Some(bar.into()), wave]))
            .into()
    }
}

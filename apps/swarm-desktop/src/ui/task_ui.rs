//! One Task for a person: who works on it, what was asked for, what happened
//! and the result. Ids, commits and tokens are under Details.

use super::inbox_ui::InboxMsg;
use super::*;
use eliot_core::api::{
    TaskGateSubject, TaskGetResponse, TaskKind, TaskStatus, TaskSteerRequest, TaskStep,
    TaskStepKind, TaskTurnControlReceipt, TaskTurnControlState,
};
use eliot_core::{AttemptRole, AttemptStatus};

#[derive(Clone, Debug)]
pub(super) enum TaskMsg {
    Open(String),
    Loaded(u64, Box<Fallible<(TaskGetResponse, Option<String>)>>),
    /// The message to the agent, typed and sent.
    Text(String, String),
    Send,
    Sent(String, Box<MutationResult<TaskTurnControlReceipt>>),
}

#[derive(Default)]
pub(super) struct TaskState {
    pub(super) id: String,
    seq: u64,
    refresh: feed::Refresh,
    snapshot: Option<TaskGetResponse>,
    /// The whole text of the report.
    report: Option<String>,
    error: Option<String>,
    text: String,
    sending: bool,
    /// What became of the last message.
    sent: Option<Result<(), String>>,
}

impl TaskState {
    /// The turn a message goes to: revision, generation and Attempt.
    fn turn(&self) -> Option<(i64, i64, String)> {
        let snapshot = self.snapshot.as_ref()?;
        let task = &snapshot.task;
        let attempt = snapshot.attempt.as_ref()?;
        (attempt.status == AttemptStatus::Running
            && attempt.authorized_rev == task.rev
            && attempt
                .role
                .matches_task(task.status, task.held_reason.as_deref()))
        .then(|| (task.rev, attempt.r#gen, attempt.id.clone()))
    }
}

impl DesktopApp {
    /// Events, recovery and explicit refresh all read the same projections.
    pub(super) fn refresh_owner_views(&mut self, tasks: bool, context: &ComponentContext<Self>) {
        if tasks {
            match self.main {
                Main::Project => self.resnapshot_project_tasks(context),
                Main::Task => self.read_task_detail(context),
                _ => {}
            }
            self.read_work(context);
        }
        self.read_inbox(context);
        self.read_inbox_counts(context);
    }

    pub(super) fn visit_task(&mut self, id: String, context: &ComponentContext<Self>) {
        self.close_popover();
        if self.panel != Panel::Closed {
            self.close_panel();
        }
        if self.task.id != id {
            self.task = TaskState {
                id,
                seq: self.task.seq,
                ..TaskState::default()
            };
        }
        if self.main != Main::Task {
            self.main = Main::Task;
            self.reprime_fields(context);
        }
        self.read_task_detail(context);
    }

    pub(super) fn read_task_detail(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        if !self.task.refresh.begin() {
            return;
        }
        self.task.seq += 1;
        let (seq, id) = (self.task.seq, self.task.id.clone());
        self.spawn_read(context, move || {
            let result = client::block_on(config_client::task_detail(&data_dir, id))
                .map_err(|error| error.user_message());
            ShellMsg::Task(TaskMsg::Loaded(seq, Box::new(result)))
        });
    }

    /// The goal of the open Task, to be changed.
    pub(super) fn task_goal(&self, id: &str) -> Option<String> {
        let snapshot = self.task.snapshot.as_ref()?;
        (snapshot.task.task_id == id)
            .then(|| snapshot.detail.as_ref()?.edit_goal.clone())
            .flatten()
    }

    pub(super) fn task_update(&mut self, message: TaskMsg, context: &ComponentContext<Self>) {
        match message {
            TaskMsg::Open(id) => self.visit_task(id, context),
            TaskMsg::Text(id, text) => {
                if id == self.task.id {
                    self.task.text = text;
                }
            }
            TaskMsg::Send => {
                let (Some((expected_rev, r#gen, attempt_id)), Ok(data_dir)) =
                    (self.task.turn(), self.data_dir.clone())
                else {
                    return;
                };
                if self.task.sending || self.task.text.trim().is_empty() {
                    return;
                }
                self.task.sending = true;
                self.task.sent = None;
                let request = TaskSteerRequest {
                    id: client::new_mutation_id(),
                    task_id: self.task.id.clone(),
                    expected_rev,
                    r#gen,
                    attempt_id,
                    text: self.task.text.clone(),
                };
                let _task = context.spawn_background(move |_| {
                    let result = client::block_on(client::call(&data_dir, &request));
                    Message::Shell(ShellMsg::Task(TaskMsg::Sent(
                        request.task_id,
                        Box::new(result),
                    )))
                });
            }
            TaskMsg::Sent(id, result) => {
                if id != self.task.id {
                    return;
                }
                self.task.sending = false;
                self.task.sent = Some(match *result {
                    Ok(receipt)
                        if matches!(
                            receipt.state,
                            TaskTurnControlState::Refused | TaskTurnControlState::Unsupported
                        ) =>
                    {
                        Err("The agent does not take messages at the moment.".to_owned())
                    }
                    Ok(_) => {
                        self.task.text.clear();
                        Ok(())
                    }
                    Err(error) => Err(error.user_message()),
                });
            }
            TaskMsg::Loaded(seq, result) if seq == self.task.seq => {
                let again = self.task.refresh.finish();
                match *result {
                    Ok((snapshot, report)) => {
                        self.task.snapshot = Some(snapshot);
                        self.task.report = report;
                        self.task.error = None;
                    }
                    Err(error) => self.task.error = Some(error),
                }
                if again {
                    self.read_task_detail(context);
                }
            }
            TaskMsg::Loaded(..) => {}
        }
    }

    pub(super) fn task_view(&self, context: &mut ViewContext<Self>) -> View {
        let state = &self.task;
        let title = state
            .snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.task.title.as_deref())
            .or_else(|| self.task_title(&state.id))
            .unwrap_or("Task");
        let mut items = vec![KeyedView::new(
            "title",
            page_ui::title(title).text_wrapping(TextWrapping::Wrap),
        )];
        if let Some(error) = &state.error {
            items.push(KeyedView::new(
                "error",
                InfoBar::new()
                    .is_open(true)
                    .is_closable(false)
                    .severity(InfoBarSeverity::Error)
                    .title("This task is not up to date")
                    .message(error),
            ));
        }
        let Some(snapshot) = &state.snapshot else {
            if state.error.is_none() {
                items.push(KeyedView::new(
                    "reading",
                    ProgressBar::new().is_indeterminate(true),
                ));
            }
            return page_ui::page("Task", tokens::layout::READING_WIDTH, items);
        };
        items.push(KeyedView::new("state", self.task_state_line(snapshot)));
        items.extend(stopped_words(snapshot).map(|words| {
            KeyedView::new(
                "asks",
                InfoBar::new()
                    .is_open(true)
                    .is_closable(false)
                    .severity(InfoBarSeverity::Warning)
                    .title("The agent needs something from you")
                    .message(words),
            )
        }));
        items.extend(self.task_actions(snapshot, context));
        items.extend(self.task_message(snapshot, context));
        let (goal, criteria) = brief(&snapshot.text);
        items.push(section("Goal"));
        items.push(KeyedView::new("goal", readable(&goal)));
        if !criteria.is_empty() {
            items.push(section("Done when"));
            let rows: Vec<KeyedView> = criteria
                .iter()
                .enumerate()
                .map(|(index, text)| KeyedView::new(index, numbered(index + 1, text)))
                .collect();
            items.push(KeyedView::new(
                "criteria",
                StackPanel::new()
                    .spacing(tokens::spacing::SM)
                    .keyed_children(rows),
            ));
        }
        let steps = snapshot
            .detail
            .as_ref()
            .map_or(&[][..], |detail| &detail.steps);
        let submitted = steps
            .iter()
            .rposition(|step| step.kind == TaskStepKind::Submitted);
        let result = state
            .report
            .as_deref()
            .or_else(|| steps[submitted?].text.as_deref());
        if !steps.is_empty() {
            items.push(section("What happened"));
            let now = crate::handoff::now_ms();
            let rows: Vec<KeyedView> = steps
                .iter()
                .enumerate()
                .map(|(index, step)| {
                    let first = !steps[..index]
                        .iter()
                        .any(|step| step.kind == TaskStepKind::Submitted);
                    let text = result.filter(|_| Some(index) == submitted);
                    let text = text.or(step.text.as_deref());
                    KeyedView::new(index, step_view(step, text, snapshot.task.kind, first, now))
                })
                .collect();
            items.push(KeyedView::new(
                "steps",
                StackPanel::new()
                    .spacing(tokens::spacing::XS)
                    .keyed_children(rows),
            ));
        }
        if let Some(result) = result {
            items.push(section("Result"));
            items.push(KeyedView::new("result", readable(result)));
        }
        items.push(KeyedView::new("details", details(snapshot)));
        page_ui::page("Task", tokens::layout::READING_WIDTH, items)
    }

    /// "Gemini reviews · 4 min" with its icon.
    fn task_state_line(&self, snapshot: &TaskGetResponse) -> View {
        let now = crate::handoff::now_ms();
        let steps = snapshot
            .detail
            .as_ref()
            .map_or(&[][..], |detail| &detail.steps);
        let mut task = snapshot.task.clone();
        task.work = self.task_work(&task.task_id).or_else(|| {
            Some(eliot_core::api::TaskWork {
                changed_at_ms: steps.last()?.at_ms,
                harness: None,
                model: None,
                role: None,
                running: false,
                started_at_ms: None,
                message: None,
            })
        });
        let (glyph, line) = self.task_line(&task, now);
        StackPanel::new()
            .orientation(Orientation::Horizontal)
            .spacing(tokens::spacing::SM)
            .children((
                FontIcon::new()
                    .glyph(glyph)
                    .font_size(tokens::icon::ROW)
                    .vertical_alignment(VerticalAlignment::Center),
                controls::body(line),
            ))
            .into()
    }

    /// Approve, Continue, Stop and Discard as they apply; the rest under "…".
    fn task_actions(
        &self,
        snapshot: &TaskGetResponse,
        context: &mut ViewContext<Self>,
    ) -> Option<KeyedView> {
        let mut choices: Vec<_> = snapshot
            .detail
            .as_ref()?
            .decisions
            .iter()
            .flat_map(|group| {
                group
                    .choices
                    .iter()
                    .map(move |action| (&group.item, action))
            })
            .collect();
        let rank = |choice: &str| match choice {
            choice if choice.starts_with("approve") => 0,
            "resume_task" => 1,
            "pause_task" => 2,
            "cancel_task" => 3,
            _ => 4,
        };
        choices.sort_by_key(|(_, action)| rank(&action.choice));
        let mut buttons = Vec::new();
        let mut menu = Vec::new();
        let mut failure = None;
        for (item, action) in choices {
            let words = inbox_ui::choice_words(&action.choice);
            let message = Message::from(InboxMsg::Choose(vec![item.clone()], action.clone()));
            failure = failure.or(self.inbox.failure(item));
            if rank(&action.choice) == 4 {
                menu.push((words, message));
                continue;
            }
            let button = Button::new()
                .is_enabled(!self.inbox.busy(item))
                .on_click(context.message(message))
                .content(words);
            buttons.push(KeyedView::new(
                format!("{}:{}", item.subject, action.choice),
                if rank(&action.choice) < 2 && buttons.is_empty() {
                    button.style(ButtonStyle::Accent)
                } else {
                    button
                },
            ));
        }
        if !menu.is_empty() {
            buttons.push(KeyedView::new(
                "more",
                inbox_ui::more_button("other choices", menu, true, context),
            ));
        }
        if buttons.is_empty() {
            return None;
        }
        let row = StackPanel::new()
            .orientation(Orientation::Horizontal)
            .spacing(tokens::spacing::SM)
            .keyed_children(buttons)
            .into();
        Some(KeyedView::new(
            "actions",
            StackPanel::new()
                .spacing(tokens::spacing::SM)
                .keyed_children(crate::views::slots([
                    Some(row),
                    failure.map(page_ui::error_line),
                ])),
        ))
    }

    /// A message to the agent at work.
    fn task_message(
        &self,
        snapshot: &TaskGetResponse,
        context: &mut ViewContext<Self>,
    ) -> Option<KeyedView> {
        let state = &self.task;
        state.turn()?;
        let binding = &snapshot.attempt.as_ref()?.route_binding;
        let name = now_ui::model_word(&binding.model);
        let id = state.id.clone();
        let field = Grid::new()
            .columns([GridLength::STAR, GridLength::Auto])
            .column_spacing(tokens::spacing::SM)
            .children((
                TextBox::new()
                    .placeholder_text(format!("Message {name}"))
                    .automation_name(format!("Message {name}"))
                    .accepts_return(true)
                    .text_wrapping(TextWrapping::Wrap)
                    .max_height(tokens::layout::GOAL_TEXT_MAX_HEIGHT)
                    .is_enabled(!state.sending)
                    .text(state.text.clone())
                    .on_text_changed(crate::views::text_edits(context.callback(move |text| {
                        Message::Shell(ShellMsg::Task(TaskMsg::Text(id.clone(), text)))
                    }))),
                Button::new()
                    .grid_column(1)
                    .vertical_alignment(VerticalAlignment::Bottom)
                    .is_enabled(
                        !state.sending
                            && !state.text.trim().is_empty()
                            && state.text.len() <= eliot_core::limits::MAX_TEXT_BYTES,
                    )
                    .on_click(context.message(Message::Shell(ShellMsg::Task(TaskMsg::Send))))
                    .content("Send"),
            ))
            .into();
        let note = state.sent.as_ref().map(|sent| match sent {
            Ok(()) => controls::secondary(format!("Sent to {name}.")).into(),
            Err(error) => page_ui::error_line(format!("Not sent: {error}")),
        });
        Some(KeyedView::new(
            "message",
            StackPanel::new()
                .spacing(tokens::spacing::XS)
                .keyed_children(crate::views::slots([Some(field), note])),
        ))
    }
}

pub(super) fn status_label(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Ready => "Ready",
        TaskStatus::Claimed => "Claimed",
        TaskStatus::Running => "Running",
        TaskStatus::Checking => "Checking",
        TaskStatus::Review => "In review",
        TaskStatus::Queued => "Queued for publication",
        TaskStatus::Integrating => "Publishing",
        TaskStatus::Held => "Held",
        TaskStatus::Done => "Done",
        TaskStatus::Cancelled => "Discarded",
    }
}

fn section(name: &'static str) -> KeyedView {
    KeyedView::new(name, page_ui::group_heading(name))
}

fn readable(text: &str) -> View {
    controls::body(text.trim())
        .text_wrapping(TextWrapping::Wrap)
        .is_text_selection_enabled(true)
        .into()
}

fn numbered(number: usize, text: &str) -> View {
    Grid::new()
        .columns([
            GridLength::Pixel(tokens::layout::LIST_MARKER_WIDTH),
            GridLength::STAR,
        ])
        .children((
            controls::body(format!("{number}.")),
            controls::body(text)
                .grid_column(1)
                .text_wrapping(TextWrapping::Wrap)
                .is_text_selection_enabled(true),
        ))
        .into()
}

/// The goal and the criteria of a Task document, without the criteria's ids.
fn brief(text: &str) -> (String, Vec<String>) {
    let mut parts: HashMap<&str, Vec<&str>> = HashMap::new();
    let mut part = "";
    for line in text.lines() {
        match line.strip_prefix("# ") {
            Some(name) => part = name.trim(),
            None => parts.entry(part).or_default().push(line),
        }
    }
    let criteria = parts.remove("Criteria").unwrap_or_default();
    (
        parts.remove("Goal").unwrap_or_default().join("\n"),
        criteria
            .iter()
            .filter_map(|line| line.strip_prefix("- "))
            .map(|line| {
                line.split_once(": ")
                    .map_or(line, |(_, text)| text)
                    .to_owned()
            })
            .collect(),
    )
}

/// What the agent of a Task that stopped for an answer asks for.
fn stopped_words(snapshot: &TaskGetResponse) -> Option<String> {
    let asks = snapshot.task.status == TaskStatus::Held
        && snapshot.task.held_reason.as_deref() == Some("blocked:input");
    let steps = &snapshot.detail.as_ref().filter(|_| asks)?.steps;
    let step = steps
        .iter()
        .rfind(|step| step.kind == TaskStepKind::Blocked)?;
    step.text.as_deref().map(plain)
}

/// A preview of the agent's words: without the commit they often open with,
/// a commit named further on by its first letters.
fn plain(text: &str) -> String {
    let words = |word: &str| {
        let hash = word.trim_end_matches(['.', ',', ';', ')', '`']);
        if hash.len() == 40 && hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            format!("{}{}", &hash[..7], &word[hash.len()..])
        } else {
            word.to_owned()
        }
    };
    let text: Vec<String> = text.trim().split(' ').map(words).collect();
    let text = text.join(" ");
    let text = text.strip_prefix("Blocked: ").unwrap_or(&text);
    let Some((first, rest)) = text.split_once([' ', ':']) else {
        return text.to_owned();
    };
    if !(7..=40).contains(&first.len()) || !first.bytes().all(|b| b.is_ascii_hexdigit()) {
        return text.to_owned();
    }
    let mut chars = rest.trim_start_matches([':', ' ']).chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

/// One step: who did what and when; the agent's own words inside, whole.
fn step_view(step: &TaskStep, text: Option<&str>, kind: TaskKind, first: bool, now: i64) -> View {
    use TaskStepKind as Kind;
    use controls::glyph;
    let who = now_ui::who(step.harness.as_deref(), step.model.as_deref());
    let (icon, words) = match step.kind {
        Kind::Submitted if kind == TaskKind::Report => {
            (glyph::EDIT, format!("{who} wrote the report"))
        }
        Kind::Submitted if first => (glyph::EDIT, format!("{who} wrote the code")),
        Kind::Submitted => (glyph::EDIT, format!("{who} made the changes")),
        Kind::ChecksFailed => (glyph::WARNING, "The checks failed".to_owned()),
        Kind::Accepted => (glyph::CHECK, format!("{who} reviewed it and found it good")),
        Kind::ChangesAsked => (
            glyph::REVIEW,
            format!("{who} reviewed it and asked for changes"),
        ),
        Kind::Analysed => (glyph::SEARCH, format!("{who} looked for what went wrong")),
        Kind::Blocked => (glyph::HOLD, format!("{who} could not go on")),
        Kind::Approved => (glyph::CHECK, "Approved".to_owned()),
        Kind::Stopped => (glyph::STOP, "Stopped by you".to_owned()),
        Kind::Continued => (glyph::RESUME, "Continued".to_owned()),
        Kind::Edited => (glyph::EDIT, "The task was changed".to_owned()),
        Kind::Merged => (glyph::MERGE, "Merged into main".to_owned()),
        Kind::Discarded => (glyph::CLOSE, "Discarded".to_owned()),
    };
    let text = text.filter(|text| !text.trim().is_empty());
    let mut lines = vec![KeyedView::new("words", controls::body(words.clone()))];
    if let Some(text) = text {
        lines.push(KeyedView::new(
            "excerpt",
            controls::secondary(plain(text).lines().next().unwrap_or_default())
                .text_trimming(TextTrimming::CharacterEllipsis),
        ));
    }
    let time = KeyedView::new(
        "time",
        controls::secondary(usage_ui::clock(step.at_ms, now)),
    );
    let header = now_ui::row(icon, lines, vec![time]);
    match text {
        Some(text) => Expander::new()
            .horizontal_alignment(HorizontalAlignment::Stretch)
            .horizontal_content_alignment(HorizontalAlignment::Stretch)
            .automation_name(words)
            .header(header)
            .content(readable(text))
            .into(),
        None => controls::card_frame()
            .padding(Thickness::new(
                tokens::spacing::MD,
                0.0,
                // The Expander's chevron column.
                tokens::height::CONTROL + tokens::spacing::MD + tokens::spacing::INSET,
                0.0,
            ))
            .min_height(tokens::height::TWO_LINE_ROW)
            .corner_radius(tokens::radius::CONTROL)
            .content(header)
            .into(),
    }
}

/// What a person needs only to repair something.
fn details(snapshot: &TaskGetResponse) -> View {
    let task = &snapshot.task;
    let mut lines = vec![
        ("Task", task.task_id.clone()),
        ("Project", task.project_id.clone()),
        ("Revision", task.rev.to_string()),
        ("State", status_label(task.status).to_owned()),
    ];
    if let Some(reason) = &task.held_reason {
        lines.push(("Reason", reason.clone()));
    }
    if let Some(detail) = &snapshot.detail {
        if let Some(wait) = &detail.wait {
            lines.push(("Waits for", wait.next_step.clone()));
        }
        if let Some(TaskGateSubject::Merge {
            base, candidate, ..
        }) = detail.gate.as_ref().map(|gate| &gate.subject)
        {
            lines.push(("Commit", candidate.clone()));
            lines.push(("Based on", base.clone()));
        }
        for attempt in detail.history.attempts.iter().rev() {
            let role = match attempt.role {
                AttemptRole::Executor => "Writer",
                AttemptRole::Reviewer => "Reviewer",
                AttemptRole::Analyst => "Analyst",
                AttemptRole::Manager => "Manager",
            };
            let mut value = attempt.attempt_id.clone();
            let usage = detail
                .usage
                .attempts
                .iter()
                .find(|usage| usage.attempt_id == attempt.attempt_id);
            if let Some(usage) = usage {
                if let Some(wall_ms) = usage.wall_ms {
                    value.push_str(&format!(" · {}", monitor::elapsed_label(wall_ms as i64)));
                }
                let totals = &usage.totals;
                if let Some(tokens) = totals.tokens.total_tokens {
                    value.push_str(&format!(" · {:.1} M tokens", tokens as f64 / 1e6));
                }
                if totals.unknown {
                    value.push_str(" · tokens unknown");
                }
                if let Some(usd) = totals.billed_usd.or(totals.estimated_usd) {
                    value.push_str(&format!(" · ${usd:.2}"));
                }
            }
            for wip in &attempt.stop_wips {
                value.push_str(&format!("\nUnfinished work saved as {}", wip.commit_oid));
            }
            lines.push((role, value));
        }
    }
    if let Some(attempt) = &snapshot.attempt {
        lines.push(("Route", attempt.route_binding.route_id.clone()));
        lines.push(("Model", attempt.route_binding.model.clone()));
    }
    let mut rows: Vec<KeyedView> = lines
        .into_iter()
        .enumerate()
        .map(|(index, (name, value))| KeyedView::new(index, page_ui::kv_text(name, value)))
        .collect();
    rows.push(KeyedView::new(
        "text",
        controls::secondary(snapshot.text.clone())
            .text_wrapping(TextWrapping::Wrap)
            .is_text_selection_enabled(true),
    ));
    Expander::new()
        .margin(Thickness::new(0.0, tokens::spacing::MD, 0.0, 0.0))
        .horizontal_alignment(HorizontalAlignment::Stretch)
        .horizontal_content_alignment(HorizontalAlignment::Stretch)
        .automation_name("Details")
        .header(controls::body("Details"))
        .content(
            StackPanel::new()
                .spacing(tokens::spacing::SM)
                .keyed_children(rows),
        )
        .into()
}

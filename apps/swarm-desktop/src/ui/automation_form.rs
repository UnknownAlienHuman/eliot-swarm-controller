//! One automation as a form: when it starts and what it does. The form
//! covers the ordinary cases; what it does not show (an event filter, a
//! folder, the checks of a Task) stays in the definition unchanged.

use super::*;
use eliot_core::api::{
    TaskDefinition, TriggerAction, TriggerCron, TriggerDefinition, TriggerOnEvent,
};

pub(super) const WHEN: [&str; 5] = [
    "Every hour",
    "Every day",
    "Every week",
    "On my own schedule",
    "When something happens",
];
pub(super) const DAYS: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];
/// The events a person names, and "Another event" for the rest.
pub(super) const EVENTS: [(&str, &str); 5] = [
    ("task.done", "A task is finished"),
    ("task.stop", "A task stops and needs something"),
    ("agent.failed", "An agent stops with an error"),
    ("agent.lost", "An agent disappears"),
    ("", "Another event"),
];
pub(super) const DO: [&str; 2] = ["Give a task", "Send a message"];

#[derive(Clone, Debug)]
pub(super) enum Field {
    Name(String),
    When(usize),
    Time(String),
    Day(usize),
    Cron(String),
    Event(usize),
    EventKind(String),
    Do(usize),
    Project(String),
    Goal(String),
    Done(String),
    To(String),
    Text(String),
}

#[derive(Clone, Debug, Default)]
pub(super) struct Form {
    /// The automation it changes; a new one has none.
    pub(super) base: Option<TriggerDefinition>,
    pub(super) name: String,
    pub(super) when: usize,
    pub(super) time: String,
    pub(super) day: usize,
    pub(super) cron: String,
    pub(super) event: usize,
    pub(super) event_kind: String,
    pub(super) act: usize,
    pub(super) project: String,
    pub(super) goal: String,
    pub(super) done: String,
    pub(super) to: String,
    pub(super) text: String,
}

/// An id in words: "nightly-check" reads "Nightly check".
pub(super) fn title(id: &str) -> String {
    let words = id.replace(['-', '_'], " ");
    let mut chars = words.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

fn id_of(name: &str) -> String {
    let words = name
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty());
    words.collect::<Vec<_>>().join("-").to_lowercase()
}

/// The form's reading of a schedule: `(when, time, day)`.
fn read_cron(expression: &str) -> (usize, String, usize) {
    let parts: Vec<&str> = expression.split_whitespace().collect();
    let number = |text: &str| text.parse::<usize>().ok();
    if let [minute, hour, "*", "*", day] = parts[..]
        && let Some(minute) = number(minute)
    {
        match (number(hour), number(day)) {
            (None, None) if hour == "*" && day == "*" => return (0, format!("00:{minute:02}"), 0),
            (Some(hour), None) if day == "*" => return (1, format!("{hour:02}:{minute:02}"), 0),
            (Some(hour), Some(day)) if day <= 7 => {
                return (2, format!("{hour:02}:{minute:02}"), (day + 6) % 7);
            }
            _ => {}
        }
    }
    (3, "09:00".to_owned(), 0)
}

fn project(definition: &TriggerDefinition) -> &str {
    match &definition.action {
        TriggerAction::Task { definition } => &definition.project_id,
        TriggerAction::Message { .. } => "",
    }
}

/// When it starts, in one line.
pub(super) fn when_words(trigger: &TriggerDefinition) -> String {
    if let Some(event) = &trigger.on_event {
        return EVENTS
            .iter()
            .find(|(kind, _)| *kind == event.kind)
            .map_or_else(
                || format!("On {}", event.kind),
                |(_, words)| (*words).to_owned(),
            );
    }
    let Some(cron) = &trigger.cron else {
        return "Never".to_owned();
    };
    let (when, time, day) = read_cron(&cron.expression);
    match when {
        0 => format!("Every hour at {}", &time[2..]),
        1 => format!("Every day at {time}"),
        2 => format!("Every {} at {time}", DAYS[day]),
        _ => format!("On schedule {}", cron.expression),
    }
}

impl Form {
    pub(super) fn new() -> Self {
        Self {
            when: 1,
            time: "09:00".to_owned(),
            ..Self::default()
        }
    }

    pub(super) fn of(trigger: &TriggerDefinition) -> Self {
        let mut form = Self {
            base: Some(trigger.clone()),
            name: title(&trigger.id),
            project: project(trigger).to_owned(),
            ..Self::new()
        };
        if let Some(cron) = &trigger.cron {
            (form.when, form.time, form.day) = read_cron(&cron.expression);
            form.cron.clone_from(&cron.expression);
        }
        if let Some(event) = &trigger.on_event {
            form.when = 4;
            let known = EVENTS.iter().position(|(kind, _)| *kind == event.kind);
            form.event = known.unwrap_or(EVENTS.len() - 1);
            form.event_kind.clone_from(&event.kind);
        }
        match &trigger.action {
            TriggerAction::Task { definition } => {
                form.goal.clone_from(&definition.goal);
                let words = |line: &String| {
                    line.split_once(": ")
                        .map_or_else(|| line.clone(), |(_, words)| words.to_owned())
                };
                form.done = definition
                    .criteria
                    .iter()
                    .map(words)
                    .collect::<Vec<_>>()
                    .join("\n");
            }
            TriggerAction::Message { to, text } => {
                form.act = 1;
                form.to.clone_from(to);
                form.text.clone_from(text);
            }
        }
        form
    }

    pub(super) fn set(&mut self, field: Field) {
        match field {
            Field::Name(text) => self.name = text,
            Field::When(at) => self.when = at,
            Field::Time(text) => self.time = text,
            Field::Day(at) => self.day = at,
            Field::Cron(text) => self.cron = text,
            Field::Event(at) => self.event = at,
            Field::EventKind(text) => self.event_kind = text,
            Field::Do(at) => self.act = at,
            Field::Project(id) => self.project = id,
            Field::Goal(text) => self.goal = text,
            Field::Done(text) => self.done = text,
            Field::To(text) => self.to = text,
            Field::Text(text) => self.text = text,
        }
    }

    fn cron(&self) -> Result<TriggerCron, String> {
        let wrong = || "Write the time as 09:30.".to_owned();
        let (hour, minute) = self.time.trim().split_once(':').ok_or_else(wrong)?;
        let hour = hour.parse::<u8>().ok().filter(|hour| *hour < 24);
        let minute = minute.parse::<u8>().ok().filter(|minute| *minute < 60);
        let (hour, minute) = hour.zip(minute).ok_or_else(wrong)?;
        let expression = match self.when {
            0 => format!("{minute} * * * *"),
            1 => format!("{minute} {hour} * * *"),
            2 => format!("{minute} {hour} * * {}", (self.day + 1) % 7),
            _ => self.cron.trim().to_owned(),
        };
        let kept = self.base.as_ref().and_then(|base| base.cron.as_ref());
        let zone = jiff::tz::TimeZone::system();
        Ok(TriggerCron {
            expression,
            timezone: kept.map_or_else(
                || zone.iana_name().unwrap_or("UTC").to_owned(),
                |cron| cron.timezone.clone(),
            ),
        })
    }

    /// The definition to save, or what is missing in words.
    pub(super) fn definition(&self) -> Result<TriggerDefinition, String> {
        let id = match &self.base {
            Some(base) if title(&base.id) == self.name.trim() => base.id.clone(),
            _ => id_of(&self.name),
        };
        if id.is_empty() {
            return Err("Give it a name with Latin letters or digits.".to_owned());
        }
        let (cron, on_event) = if self.when == 4 {
            let kind = match EVENTS[self.event].0 {
                "" => self.event_kind.trim(),
                kind => kind,
            };
            if kind.is_empty() {
                return Err("Name the event.".to_owned());
            }
            let kept = self.base.as_ref().and_then(|base| base.on_event.clone());
            let kept = kept.filter(|event| event.kind == kind);
            let event = kept.unwrap_or_else(|| TriggerOnEvent {
                kind: kind.to_owned(),
                ..Default::default()
            });
            (None, Some(event))
        } else {
            (Some(self.cron()?), None)
        };
        let action = if self.act == 1 {
            if self.to.trim().is_empty() || self.text.trim().is_empty() {
                return Err("Choose who gets the message and write it.".to_owned());
            }
            TriggerAction::Message {
                to: self.to.trim().to_owned(),
                text: self.text.trim().to_owned(),
            }
        } else {
            let goal = self.goal.trim();
            if self.project.is_empty() || goal.is_empty() {
                return Err("Choose the project and write what should be done.".to_owned());
            }
            let criteria: Vec<String> = self
                .done
                .split(['\r', '\n'])
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .enumerate()
                .map(|(at, line)| format!("C{}: {line}", at + 1))
                .collect();
            if criteria.is_empty() {
                return Err("Write how to see that it is done.".to_owned());
            }
            let kept = self.base.as_ref().map(|base| &base.action);
            let mut definition = match kept {
                Some(TriggerAction::Task { definition }) => definition.clone(),
                _ => Box::new(TaskDefinition {
                    project_id: String::new(),
                    source_request: String::new(),
                    goal: String::new(),
                    criteria: Vec::new(),
                    scope: Vec::new(),
                    constraints: Vec::new(),
                    required_sources: Vec::new(),
                    checks: Vec::new(),
                    kind: eliot_core::api::TaskKind::Change,
                    mode: eliot_core::api::TaskMode::Direct,
                    class: None,
                    review: None,
                    depends: Vec::new(),
                }),
            };
            if definition.goal != goal {
                goal.clone_into(&mut definition.source_request);
                goal.clone_into(&mut definition.goal);
            }
            definition.project_id.clone_from(&self.project);
            definition.criteria = criteria;
            TriggerAction::Task { definition }
        };
        Ok(TriggerDefinition {
            id,
            enabled: self.base.as_ref().is_none_or(|base| base.enabled),
            workflow: "default".to_owned(),
            cron,
            on_event,
            folder: self.base.as_ref().and_then(|base| base.folder.clone()),
            action,
        })
    }
}

impl DesktopApp {
    /// The registered projects as `(id, name)`.
    pub(super) fn named_projects(&self) -> Vec<(String, String)> {
        let checkouts = self.checkouts();
        let mut rows: Vec<(String, String)> = checkouts
            .iter()
            .filter_map(|checkout| {
                let id = checkout.registration_ids.first()?.clone();
                Some((id, self.place_title_in(&checkout.path, &checkouts)))
            })
            .collect();
        rows.sort_by(|a, b| a.1.cmp(&b.1));
        rows
    }

    pub(super) fn automation_form(&self, form: &Form, context: &mut ViewContext<Self>) -> View {
        let wide = tokens::layout::ENUM_WIDTH;
        let mut rows: Vec<KeyedView> = Vec::new();
        {
            let mut row = |key: &'static str, label: &str, control: View| {
                rows.push(KeyedView::new(
                    key,
                    controls::form_row(label, control, None),
                ));
            };
            let text =
                |name: &'static str, value: &str, make: fn(String) -> Field| {
                    controls::field()
                        .text(value)
                        .automation_name(name)
                        .on_text_changed(crate::views::text_edits(context.callback(move |text| {
                            Message::Triggers(TriggersMsg::Field(make(text)))
                        })))
                };
            row("name", "Name", text("Name", &form.name, Field::Name).into());
            let name = text("Time", &form.time, Field::Time)
                .width(tokens::layout::NUMBER_WIDTH)
                .horizontal_alignment(HorizontalAlignment::Left);
            let cron = text("Schedule", &form.cron, Field::Cron)
                .placeholder_text("30 9 1 * * (minute, hour, day, month, weekday)");
            let kind = text("Event name", &form.event_kind, Field::EventKind)
                .placeholder_text("git.committed");
            let goal = text("What should be done", &form.goal, Field::Goal)
                .accepts_return(true)
                .text_wrapping(TextWrapping::Wrap)
                .min_height(tokens::height::TWO_LINE_ROW * 2.0);
            let done = text("How to see that it is done", &form.done, Field::Done)
                .accepts_return(true)
                .text_wrapping(TextWrapping::Wrap)
                .min_height(tokens::height::TWO_LINE_ROW)
                .placeholder_text("One line for each thing to check");
            let message = text("Message", &form.text, Field::Text)
                .accepts_return(true)
                .text_wrapping(TextWrapping::Wrap)
                .min_height(tokens::height::TWO_LINE_ROW * 2.0);
            let choice = |name: &'static str,
                          items: Vec<String>,
                          at: Option<usize>,
                          pick: Rc<dyn Fn(usize) -> Field>| {
                ComboBox::new()
                    .items_source(items)
                    .selected_index(at)
                    .width(wide)
                    .horizontal_alignment(HorizontalAlignment::Left)
                    .automation_name(name)
                    .on_selection_changed(context.callback(
                        move |index: Option<usize>| match index {
                            Some(index) if Some(index) != at => {
                                Message::Triggers(TriggersMsg::Field(pick(index)))
                            }
                            _ => Message::Menu(MenuMsg::Ignored),
                        },
                    ))
            };
            let words = |items: &[&str]| items.iter().map(|item| (*item).to_owned()).collect();
            row(
                "when",
                "Start",
                choice("Start", words(&WHEN), Some(form.when), Rc::new(Field::When)).into(),
            );
            if form.when == 2 {
                row(
                    "day",
                    "Day",
                    choice("Day", words(&DAYS), Some(form.day), Rc::new(Field::Day)).into(),
                );
            }
            match form.when {
                0..=2 => row("time", "Time", name.into()),
                3 => row("cron", "Schedule", cron.into()),
                _ => {
                    let items = EVENTS
                        .iter()
                        .map(|(_, words)| (*words).to_owned())
                        .collect();
                    row(
                        "event",
                        "Event",
                        choice("Event", items, Some(form.event), Rc::new(Field::Event)).into(),
                    );
                    if EVENTS[form.event].0.is_empty() {
                        row("kind", "Event name", kind.into());
                    }
                }
            }
            row(
                "do",
                "Then",
                choice("Then", words(&DO), Some(form.act), Rc::new(Field::Do)).into(),
            );
            if form.act == 0 {
                let projects = self.named_projects();
                let at = projects.iter().position(|(id, _)| *id == form.project);
                let names = projects.iter().map(|(_, name)| name.clone()).collect();
                row(
                    "project",
                    "Project",
                    choice(
                        "Project",
                        names,
                        at,
                        Rc::new(move |at| Field::Project(projects[at].0.clone())),
                    )
                    .into(),
                );
                row("goal", "What", goal.into());
                row("done", "Done when", done.into());
            } else {
                let chats: Vec<(String, String)> = self
                    .nav
                    .agents
                    .iter()
                    .filter(|agent| !agent.native_child && agent.task.is_none())
                    .map(|agent| (agent.id.clone(), self.agent_label(agent)))
                    .collect();
                let at = chats.iter().position(|(id, _)| *id == form.to);
                let names = chats.iter().map(|(_, name)| name.clone()).collect();
                row(
                    "to",
                    "To",
                    choice(
                        "To",
                        names,
                        at,
                        Rc::new(move |at| Field::To(chats[at].0.clone())),
                    )
                    .into(),
                );
                row("text", "Message", message.into());
            }
        }
        StackPanel::new()
            .spacing(tokens::spacing::SM)
            .keyed_children(rows)
            .into()
    }
}

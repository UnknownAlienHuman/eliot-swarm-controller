//! The Settings pages over the daemon's own sections (skeleton 5.11):
//! Owner rules (`[owner_rules]`), Attention (`[daemon.attention.*]`),
//! Accounts & proxies (`[accounts]`, `[proxies]`, read here and edited in
//! the settings file), Daemon (`on_restart`, `log_level`, `chats_root`)
//! and Retention (`[daemon.retention]`). Each row is a title, one sentence
//! and its control; switches and dropdowns save at once, numbers and text
//! when typing rests, the owner rules text with Save.

use super::*;
use model::DaemonEdit;

/// A row's switch over a `[daemon]` key, keyed by its state.
fn daemon_switch(
    context: &mut ViewContext<DesktopApp>,
    daemon: &Value,
    pointer: &'static str,
    default: bool,
    name: &str,
) -> View {
    let on = model::daemon_bool(daemon, pointer, default);
    Grid::new()
        .keyed_children(vec![KeyedView::new(
            format!("{pointer}:{on}"),
            ToggleSwitch::new()
                .is_on(on)
                .min_width(0.0)
                .automation_name(name)
                .on_toggled(context.callback(move |on: bool| {
                    Message::Settings(SettingsMsg::DaemonEdit(DaemonEdit::Switch(pointer, on)))
                })),
        )])
        .into()
}

/// A row's number box over a `[daemon]` key, in units of `unit` of what the
/// key holds; empty removes the key.
fn daemon_number(
    context: &mut ViewContext<DesktopApp>,
    daemon: &Value,
    pointer: &'static str,
    unit: f64,
    name: &str,
) -> View {
    NumberBox::new()
        .width(tokens::layout::NUMBER_WIDTH)
        .minimum(1.0 / unit)
        .value(model::daemon_number(daemon, pointer).map(|value| value / unit))
        .automation_name(name)
        .on_value_changed(context.callback(move |value: Option<f64>| {
            let value = value.map(|value| value * unit);
            Message::Settings(SettingsMsg::DaemonEdit(DaemonEdit::Number(pointer, value)))
        }))
        .into()
}

/// A row's dropdown over a `[daemon]` key: `(value, label)` choices.
fn daemon_choice(
    context: &mut ViewContext<DesktopApp>,
    daemon: &Value,
    pointer: &'static str,
    choices: &'static [(&'static str, &'static str)],
    name: &str,
) -> View {
    // The first entry is the daemon's default: what an absent key means.
    // An absent key selects it, so the list shows the stored state and
    // choosing it again leaves the key absent.
    let current = model::daemon_text(daemon, pointer);
    let index = if current.is_empty() {
        0
    } else {
        choices
            .iter()
            .position(|(value, _)| *value == current)
            .map_or(0, |index| index + 1)
    };
    let labels: Vec<String> = std::iter::once(format!("Default ({})", choices[0].1))
        .chain(choices.iter().map(|(_, label)| (*label).to_owned()))
        .collect();
    Grid::new()
        .keyed_children(vec![KeyedView::new(
            format!("{pointer}:{index}"),
            ComboBox::new()
                .width(tokens::page::SETTINGS_CONTROL)
                .items_source(labels)
                .selected_index(Some(index))
                .automation_name(name)
                // A selection WinUI reports for the list it was given is the
                // value shown: the edit then changes nothing.
                .on_selection_changed(context.callback(move |index: Option<usize>| {
                    Message::Settings(SettingsMsg::DaemonEdit(match index {
                        Some(0) => DaemonEdit::Text(pointer, String::new()),
                        Some(index) => match choices.get(index - 1) {
                            Some((value, _)) => DaemonEdit::Choice(pointer, value),
                            None => DaemonEdit::Unchanged,
                        },
                        None => DaemonEdit::Unchanged,
                    }))
                })),
        )])
        .into()
}

/// One attention kind: its title and sentence, its `enabled` key and default,
/// its wait key and default when it takes one, and its one opt-in step.
struct Kind {
    title: &'static str,
    sentence: &'static str,
    enabled: &'static str,
    enabled_default: bool,
    threshold: Option<(&'static str, i64)>,
    step: Option<(&'static str, &'static str, &'static str)>,
}

/// The kinds of `docs/spec/configuration.md` (automatic attention).
const ATTENTION: [Kind; 6] = [
    Kind {
        title: "An agent does nothing",
        sentence: "Ask it once when it is silent, runs no tools and changes no files. Tell you if that goes on.",
        enabled: "/attention/no_progress/enabled",
        enabled_default: true,
        threshold: Some(("/attention/no_progress/threshold_secs", 1800)),
        step: Some((
            "/attention/no_progress/interrupt",
            "Interrupt it",
            "If it stays silent after the question, stop what it does.",
        )),
    },
    Kind {
        title: "An agent works but changes no files",
        sentence: "Ask it once. Tell you if that goes on.",
        enabled: "/attention/no_code_progress/enabled",
        enabled_default: false,
        threshold: Some(("/attention/no_code_progress/threshold_secs", 900)),
        step: None,
    },
    Kind {
        title: "A helper of an agent is silent",
        sentence: "Tell the agent that started it.",
        enabled: "/attention/children_unattended/enabled",
        enabled_default: true,
        threshold: Some(("/attention/children_unattended/threshold_secs", 900)),
        step: None,
    },
    Kind {
        title: "An agent ended unexpectedly",
        sentence: "Tell you when its program closes in the middle of the work.",
        enabled: "/attention/agent_lost/enabled",
        enabled_default: true,
        threshold: None,
        step: None,
    },
    Kind {
        title: "An agent app does not answer",
        sentence: "Tell you when Swarm loses contact with it.",
        enabled: "/attention/source_unhealthy/enabled",
        enabled_default: true,
        threshold: None,
        step: None,
    },
    Kind {
        title: "A model refuses to work",
        sentence: "Tell you when its limit is used up or you are signed out.",
        enabled: "/attention/provider_refusal/enabled",
        enabled_default: true,
        threshold: None,
        step: None,
    },
];

/// How a `[daemon]` value reads in the confirmation.
#[derive(Clone, Copy)]
enum Unit {
    /// A switch, on by default or not.
    Switch(bool),
    /// Seconds, read as minutes.
    Minutes,
    Seconds,
    /// A retention window: unset keeps everything.
    Days,
    WindowSeconds,
    Choice(&'static [(&'static str, &'static str)]),
    Text,
}

/// What a change does, as the confirmation says it.
#[derive(Clone, Copy)]
enum Effect {
    NextStart,
    AtOnce,
    /// A retention window: shortening it deletes history.
    Deletes,
}

const RESTART_CHOICES: &[(&str, &str)] = &[("continue", "Continue"), ("hold", "Hold")];
const LOG_CHOICES: &[(&str, &str)] = &[("standard", "Standard"), ("debug", "Debug")];

/// Every `[daemon]` key the three pages edit, for the confirmation.
fn daemon_fields() -> Vec<(&'static str, String, Unit, Effect)> {
    let mut fields = Vec::new();
    for kind in &ATTENTION {
        fields.push((
            kind.enabled,
            kind.title.to_owned(),
            Unit::Switch(kind.enabled_default),
            Effect::AtOnce,
        ));
        if let Some((threshold, _)) = kind.threshold {
            fields.push((
                threshold,
                format!("{}: wait", kind.title),
                Unit::Minutes,
                Effect::AtOnce,
            ));
        }
        if let Some((pointer, title, _)) = kind.step {
            fields.push((
                pointer,
                title.to_owned(),
                Unit::Switch(false),
                Effect::AtOnce,
            ));
        }
    }
    fields.extend([
        (
            "/on_restart",
            "On restart".to_owned(),
            Unit::Choice(RESTART_CHOICES),
            Effect::NextStart,
        ),
        (
            "/log_level",
            "Log level".to_owned(),
            Unit::Choice(LOG_CHOICES),
            Effect::AtOnce,
        ),
        (
            "/chats_root",
            "Chats folder".to_owned(),
            Unit::Text,
            Effect::NextStart,
        ),
        (
            "/retention/events_days",
            "Events kept".to_owned(),
            Unit::Days,
            Effect::Deletes,
        ),
        (
            "/retention/commands_days",
            "Commands kept".to_owned(),
            Unit::Days,
            Effect::Deletes,
        ),
        (
            "/retention/mail_days",
            "Mail kept".to_owned(),
            Unit::Days,
            Effect::Deletes,
        ),
        (
            "/retention/processes_seconds",
            "Exited processes kept".to_owned(),
            Unit::WindowSeconds,
            Effect::Deletes,
        ),
        (
            "/retention/interval_seconds",
            "Retention check every".to_owned(),
            Unit::Seconds,
            Effect::AtOnce,
        ),
        (
            "/retention/compact_on_start",
            "Compact at start".to_owned(),
            Unit::Switch(false),
            Effect::NextStart,
        ),
    ]);
    fields
}

/// A value in words.
fn value_words(value: Option<&Value>, unit: Unit) -> String {
    match (unit, value) {
        (Unit::Switch(default), value) => {
            if value.and_then(Value::as_bool).unwrap_or(default) {
                "on".to_owned()
            } else {
                "off".to_owned()
            }
        }
        (Unit::Days, Some(value)) => format!("{value} days"),
        (Unit::Minutes, Some(value)) => {
            format!("{} min", value.as_f64().unwrap_or_default() / 60.0)
        }
        (Unit::WindowSeconds | Unit::Seconds, Some(value)) => format!("{value} s"),
        (Unit::Days | Unit::WindowSeconds, None) => "forever".to_owned(),
        (Unit::Minutes | Unit::Seconds, None) => "the default".to_owned(),
        (Unit::Choice(choices), None) => format!("Default ({})", choices[0].1),
        (Unit::Choice(choices), Some(value)) => {
            let value = value.as_str().unwrap_or_default();
            choices
                .iter()
                .find(|(key, _)| *key == value)
                .map_or_else(|| value.to_owned(), |(_, label)| (*label).to_owned())
        }
        (Unit::Text, Some(value)) => value.as_str().unwrap_or_default().to_owned(),
        (Unit::Text, None) => "the default".to_owned(),
    }
}

/// The changes between the saved `[daemon]` section and the draft, one
/// sentence each, and whether one of them deletes history.
pub(super) fn daemon_changes(base: &Value, draft: &Value) -> (Vec<String>, bool) {
    let mut lines = Vec::new();
    let mut deletes = false;
    for (pointer, label, unit, effect) in daemon_fields() {
        let (before, after) = (base.pointer(pointer), draft.pointer(pointer));
        let (was, now) = (value_words(before, unit), value_words(after, unit));
        if was == now {
            continue;
        }
        let effect = match effect {
            Effect::NextStart => "Applies at the daemon's next start.".to_owned(),
            Effect::AtOnce => "Applies at once.".to_owned(),
            Effect::Deletes => {
                let shorter = match (
                    before.and_then(Value::as_i64),
                    after.and_then(Value::as_i64),
                ) {
                    (Some(before), Some(after)) => after < before,
                    (None, Some(_)) => true,
                    _ => false,
                };
                if shorter {
                    deletes = true;
                    "Older history is deleted at the next retention pass and cannot be read back."
                        .to_string()
                } else {
                    "Nothing more is deleted.".to_owned()
                }
            }
        };
        lines.push(format!("{label}: {was} → {now}. {effect}"));
    }
    (lines, deletes)
}

impl DesktopApp {
    /// The confirmation before the daemon's settings save: each change and
    /// what it does (Retention deletes history; the rest apply at the
    /// daemon's next start or at once).
    pub(in crate::ui) fn daemon_confirmation(
        &self,
        context: &mut ViewContext<Self>,
    ) -> ContentDialog {
        let (lines, deletes) =
            daemon_changes(&self.settings.base(Section::Daemon), &self.settings.daemon);
        let mut rows: Vec<KeyedView> = lines
            .iter()
            .enumerate()
            .map(|(index, line)| {
                KeyedView::new(
                    index,
                    controls::body(format!("• {line}")).text_wrapping(TextWrapping::Wrap),
                )
            })
            .collect();
        if rows.is_empty() {
            rows.push(KeyedView::new(
                "none",
                controls::body("Nothing changed on this page.").text_wrapping(TextWrapping::Wrap),
            ));
        }
        let save = if deletes {
            controls::destructive()
        } else {
            controls::filled()
        };
        super::super::dialog_ui::surface(
            context,
            self.dialog.epoch,
            if deletes {
                "Save and delete older history?".to_owned()
            } else {
                "Save these daemon settings?".to_owned()
            },
            StackPanel::new()
                .spacing(tokens::spacing::SM)
                .keyed_children(rows)
                .into(),
            super::super::dialog_ui::actions(
                controls::text_button()
                    .element_ref(&self.dialog.close)
                    .automation_name("Cancel")
                    .on_click(
                        context.message(Message::Settings(SettingsMsg::DaemonConfirmed(false))),
                    )
                    .content(controls::label("Cancel"))
                    .into(),
                View::from(
                    save.element_ref(&self.dialog.primary)
                        .is_enabled(!lines.is_empty())
                        .automation_name("Save the daemon settings")
                        .on_click(
                            context.message(Message::Settings(SettingsMsg::DaemonConfirmed(true))),
                        )
                        .content(controls::label("Save")),
                ),
            ),
            tokens::layout::DIALOG_WIDTH,
        )
    }

    /// Owner rules: the text every agent receives at its start.
    pub(super) fn owner_rules_page(&self, context: &mut ViewContext<Self>) -> View {
        let text = model::owner_rules_text(&self.settings.owner_rules);
        let bytes = text.len();
        let dirty = self.settings.dirty(Page::OwnerRules);
        StackPanel::new()
            .spacing(tokens::spacing::SM)
            .children((
                controls::card_title("Rules for every agent"),
                controls::settings_card(vec![KeyedView::new(
                    "text",
                    StackPanel::new()
                        .spacing(tokens::spacing::SM)
                        .margin(Thickness::xy(0.0, tokens::spacing::INSET))
                        .children((
                            controls::secondary("Sent to each new task at its start.")
                                .text_wrapping(TextWrapping::Wrap),
                            controls::field()
                                .text(text)
                                .accepts_return(true)
                                .text_wrapping(TextWrapping::Wrap)
                                .min_height(tokens::layout::SOURCE_MIN_HEIGHT)
                                .max_height(tokens::layout::SOURCE_MAX_HEIGHT)
                                .is_enabled(!self.settings.busy())
                                .automation_name("Owner rules")
                                .on_text_changed(crate::views::text_edits(context.callback(
                                    |text| Message::Settings(SettingsMsg::OwnerRulesText(text)),
                                ))),
                            controls::secondary(if bytes > 8 * 1024 {
                                format!(
                                    "{bytes} bytes: longer than 8 KiB, which agents read slowly."
                                )
                            } else {
                                format!("{bytes} bytes")
                            }),
                        )),
                )]),
                self.save_bar(Page::OwnerRules, dirty, context),
            ))
            .into()
    }

    /// Attention: the daemon's reactions by kind, each with its default; the
    /// wait before asking and the opt-in steps.
    pub(super) fn attention_page(&self, context: &mut ViewContext<Self>) -> View {
        let daemon = &self.settings.daemon;
        let mut rows: Vec<KeyedView> = Vec::new();
        for kind in &ATTENTION {
            rows.push(KeyedView::new(
                kind.enabled,
                controls::setting_row(
                    kind.title,
                    kind.sentence,
                    daemon_switch(
                        context,
                        daemon,
                        kind.enabled,
                        kind.enabled_default,
                        kind.title,
                    ),
                ),
            ));
            if let Some((threshold, default)) = kind.threshold {
                rows.push(KeyedView::new(
                    threshold,
                    controls::setting_row(
                        &format!("{}: wait", kind.title),
                        &format!("Minutes. Leave empty for {}.", default / 60),
                        daemon_number(
                            context,
                            daemon,
                            threshold,
                            60.0,
                            &format!("{}: wait in minutes", kind.title),
                        ),
                    ),
                ));
            }
            if let Some((pointer, title, sentence)) = kind.step {
                rows.push(KeyedView::new(
                    pointer,
                    controls::setting_row(
                        title,
                        sentence,
                        daemon_switch(context, daemon, pointer, false, title),
                    ),
                ));
            }
        }
        StackPanel::new()
            .spacing(tokens::spacing::SM)
            .children((
                controls::card_title("Reactions"),
                controls::settings_card(rows),
                self.save_bar(
                    Page::Attention,
                    self.settings.dirty(Page::Attention),
                    context,
                ),
            ))
            .into()
    }

    /// Accounts & proxies: what the settings hold, by name; they are
    /// edited in the settings file.
    pub(super) fn accounts_page(&self, context: &mut ViewContext<Self>) -> View {
        let list = |section: Section, what: &str, mut rows: Vec<KeyedView>| -> Vec<KeyedView> {
            let value = self.settings.base(section);
            let entries: Vec<(String, String)> = value
                .as_object()
                .map(|object| {
                    object
                        .iter()
                        .map(|(name, entry)| {
                            let words = entry
                                .as_object()
                                .map(|fields| {
                                    fields
                                        .iter()
                                        .filter(|(_, value)| {
                                            value.is_string()
                                                || value.is_number()
                                                || value.is_boolean()
                                        })
                                        .filter(|(key, _)| {
                                            !["secret", "token", "key", "password"]
                                                .iter()
                                                .any(|hidden| key.contains(hidden))
                                        })
                                        .map(|(key, value)| {
                                            format!(
                                                "{key} = {}",
                                                value.to_string().trim_matches('"')
                                            )
                                        })
                                        .collect::<Vec<_>>()
                                        .join(" · ")
                                })
                                .unwrap_or_default();
                            (name.clone(), words)
                        })
                        .collect()
                })
                .unwrap_or_default();
            if entries.is_empty() && rows.is_empty() {
                return vec![KeyedView::new(
                    "none",
                    controls::setting_row(&format!("No {what}"), "None is configured.", None),
                )];
            }
            rows.extend(entries.into_iter().map(|(name, words)| {
                KeyedView::new(name.clone(), controls::setting_row(&name, &words, None))
            }));
            rows
        };
        let mut accounts = Vec::new();
        if let Some(inventory) = self.harness_ui() {
            for entry in &inventory.harnesses {
                if entry.installed && entry.ui.as_ref().is_some_and(|ui| ui.native_login) {
                    let name = crate::picker::harness_label(&entry.harness);
                    let button = controls::tonal()
                        .automation_name(format!("Sign in to {name}"))
                        .on_click(context.message(Message::Settings(SettingsMsg::SignIn(
                            entry.harness.clone(),
                        ))))
                        .content(controls::label("Sign in"));
                    accounts.push(KeyedView::new(
                        format!("login:{}", entry.harness),
                        controls::setting_row(
                            name,
                            "Use the app’s own sign-in for Swarm.",
                            View::from(button),
                        ),
                    ));
                }
            }
        }
        StackPanel::new()
            .spacing(tokens::spacing::SM)
            .children((
                controls::card_title("Accounts"),
                controls::settings_card(list(Section::Accounts, "accounts", accounts)),
                controls::card_title("Proxies"),
                controls::settings_card(list(Section::Proxies, "proxies", Vec::new())),
                controls::text_button()
                    .horizontal_alignment(HorizontalAlignment::Left)
                    .automation_name("Edit in Settings file & history")
                    .on_click(
                        context
                            .message(Message::Settings(SettingsMsg::PageSelected(Page::Advanced))),
                    )
                    .content(controls::label("Edit in Settings file & history")),
            ))
            .into()
    }

    /// Daemon: what a restart does, how much the log says, where chats
    /// work.
    pub(super) fn daemon_page(&self, context: &mut ViewContext<Self>) -> View {
        const RESTART: &[(&str, &str)] = RESTART_CHOICES;
        const LOG: &[(&str, &str)] = LOG_CHOICES;
        let daemon = &self.settings.daemon;
        let chats = crate::nav::display_path(&model::daemon_text(daemon, "/chats_root"));
        StackPanel::new()
            .spacing(tokens::spacing::SM)
            .children((
                controls::card_title("Swarm"),
                controls::settings_card(
                    vec![
                        KeyedView::new(
                            "restart",
                            controls::setting_row(
                                "On restart",
                                "Continue resumes interrupted work after a restart; Hold leaves it for you.",
                                daemon_choice(context, daemon, "/on_restart", RESTART, "On restart"),
                            ),
                        ),
                        KeyedView::new(
                            "log",
                            controls::setting_row(
                                "Log level",
                                "Debug writes everything to daemon.log; it applies at once.",
                                daemon_choice(context, daemon, "/log_level", LOG, "Log level"),
                            ),
                        ),
                        KeyedView::new(
                            "chats",
                            controls::setting_row(
                                "Chats folder",
                                "Where chats without a project work; empty uses the data folder.",
                                View::from(controls::field()
                                    .width(tokens::page::SETTINGS_CONTROL)
                                    .text(chats)
                                    .placeholder_text("Default")
                                    .automation_name("Chats folder")
                                    .on_text_changed(crate::views::text_edits(context.callback(|text| {
                                        Message::Settings(SettingsMsg::DaemonEdit(
                                            DaemonEdit::Text("/chats_root", text),
                                        ))
                                    }))))
                                    ,
                            ),
                        ),
                    ],
                ),
                self.save_bar(Page::Daemon, self.settings.dirty(Page::Daemon), context),
            )).into()
    }

    /// Retention: how long the store keeps events, commands and mail.
    pub(super) fn retention_page(&self, context: &mut ViewContext<Self>) -> View {
        let daemon = &self.settings.daemon;
        let windows: [(&'static str, &str, &str); 5] = [
            (
                "/retention/events_days",
                "Events",
                "Days of events to keep; empty keeps every event.",
            ),
            (
                "/retention/commands_days",
                "Commands",
                "Days of finished commands to keep; empty keeps them all.",
            ),
            (
                "/retention/mail_days",
                "Mail",
                "Days of read mail to keep; empty keeps it all.",
            ),
            (
                "/retention/processes_seconds",
                "Exited processes",
                "Seconds to keep exited child processes; empty keeps them.",
            ),
            (
                "/retention/interval_seconds",
                "Check every",
                "Seconds between retention passes, 1 to 86400; empty is 300.",
            ),
        ];
        let mut rows: Vec<KeyedView> = windows
            .into_iter()
            .map(|(pointer, title, sentence)| {
                KeyedView::new(
                    pointer,
                    controls::setting_row(
                        title,
                        sentence,
                        daemon_number(context, daemon, pointer, 1.0, title),
                    ),
                )
            })
            .collect();
        rows.push(KeyedView::new(
            "compact",
            controls::setting_row(
                "Compact at start",
                "Reclaim the store's free space when Swarm starts (needs about twice its size free).",
                daemon_switch(
                    context,
                    daemon,
                    "/retention/compact_on_start",
                    false,
                    "Compact at start",
                ),
            ),
        ));
        StackPanel::new()
            .spacing(tokens::spacing::SM)
            .children((
                controls::card_title("History"),
                controls::settings_card(rows),
                self.save_bar(
                    Page::Retention,
                    self.settings.dirty(Page::Retention),
                    context,
                ),
            ))
            .into()
    }
}

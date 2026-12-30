//! WinUI views for the Settings pages Models and profiles.
//!
//! Profiles: one document draft (the `profiles` settings section as
//! `[profiles.*]` TOML) shown both as a few common form fields for the
//! selected profile and, on request, as the full source text; both edit the
//! same text. A form change saves at once through the daemon; typed source
//! keeps the Settings save bar; an invalid draft stays here.

use jiff::ZonedDateTime;
use windows_reactor::*;

use crate::profiles::{self, FormField};
use crate::ui::tokens;
use eliot_core::api::{ProfileCommandIssue, ProfileSummary};

/// A note: secondary text, wrapped and selectable.
fn small(text: impl Into<String>) -> TextBlock {
    crate::controls::secondary(text)
        .text_wrapping(TextWrapping::Wrap)
        .is_text_selection_enabled(true)
}

/// A failure note: the secondary size at full emphasis in the error color.
fn error_note(text: impl Into<String>) -> TextBlock {
    crate::controls::text(text, tokens::text::CAPTION)
        .foreground(ThemeBrush::SystemCritical)
        .text_wrapping(TextWrapping::Wrap)
        .is_text_selection_enabled(true)
}

/// State the Models and profiles section renders.
pub struct ProfilesData<'a> {
    pub file_valid: bool,
    pub file_error: Option<&'a str>,
    pub editable: bool,
    pub reason: Option<&'a str>,
    pub draft: &'a str,
    /// The source TextBox's own text, bound back unchanged.
    pub view: &'a str,
    pub selected: Option<&'a str>,
    pub duplicate_name: &'a str,
    pub status: &'a str,
    pub busy: bool,
    pub summaries: &'a [ProfileSummary],
    pub command_issue: Option<&'a ProfileCommandIssue>,
    /// A preset's title and the line under it.
    pub words: &'a dyn Fn(&str) -> (String, String),
    /// The TOML source editor is shown.
    pub source_open: bool,
    /// The selected profile's enumerated fields, with its harness's values.
    pub fields: Option<Vec<FormField>>,
    /// The selected profile's Model control: a field that opens the
    /// catalogue picker as its flyout.
    pub model: Option<View>,
    /// The selected profile's harness in the owner's words ("Claude Code").
    pub harness: Option<&'a str>,
    /// The selected profile's Subagents section.
    pub subagents: Option<SubagentsForm>,
    /// Why the last change was refused: the field key it names (a profile
    /// key, `new` or `duplicate`) and the reason in plain words.
    pub field_error: Option<(&'a str, &'a str)>,
    pub new_name: &'a str,
    /// The new preset's harness: an index in [`crate::picker::HARNESSES`].
    pub new_harness: usize,
}

/// The selected profile's subagent settings.
pub struct SubagentsForm {
    /// The other presets and whether this one may start each
    /// (`child_profiles`); `None` when the value is source-only.
    pub children: Option<Vec<(String, bool)>>,
    /// The harness's own subagents are allowed (`native_subagents`).
    pub native_allowed: bool,
    /// Whether the harness can enforce a `native_subagents = "deny"` setting.
    pub native_can_deny: Option<bool>,
    /// The `control` scope as written (`self` when absent); `None` when the
    /// value is source-only.
    pub control: Option<String>,
}

/// Callbacks the Models and profiles section emits.
pub struct ProfilesActions {
    pub draft_changed: Callback<String>,
    pub select: Callback<Option<String>>,
    pub duplicate_name_changed: Callback<String>,
    pub duplicate: Callback<()>,
    pub toggle_source: Callback<()>,
    /// One per [`ProfilesData::fields`] entry: a dropdown index picked.
    pub choice_picked: Vec<Callback<Option<usize>>>,
    /// One per [`SubagentsForm::children`] entry: checked or unchecked.
    pub child_toggled: Vec<Callback<bool>>,
    pub native_toggled: Callback<bool>,
    pub control_toggled: Callback<bool>,
    pub new_name_changed: Callback<String>,
    pub new_harness_picked: Callback<Option<usize>>,
    pub create: Callback<()>,
}

/// A setting's value in words.
fn choice_words(value: &str) -> String {
    match value {
        "danger-full-access" | "bypassPermissions" => "Full access".to_owned(),
        "workspace-write" => "Its own folder".to_owned(),
        "read-only" => "Read only".to_owned(),
        "never" => "Never ask".to_owned(),
        "dontAsk" => "Refuse instead of asking".to_owned(),
        "on-request" => "Ask when the agent wants to".to_owned(),
        "on-failure" => "Ask after a failure".to_owned(),
        "untrusted" => "Ask for unknown commands".to_owned(),
        "acceptEdits" => "Edit files without asking".to_owned(),
        value => crate::quota::sentence(&crate::picker::effort_name(value)),
    }
}

/// A switch keyed by its state (WinUI keeps a toggled switch's own state
/// otherwise), as General's and Cloud MCP's.
fn switch(key: &str, on: bool, enabled: bool, name: String, toggled: Callback<bool>) -> View {
    Grid::new()
        .keyed_children(vec![KeyedView::new(
            format!("{key}:{on}:{enabled}"),
            ToggleSwitch::new()
                .is_on(on)
                .is_enabled(enabled)
                .on_content("")
                .off_content("")
                .min_width(0.0)
                .automation_name(name)
                .on_toggled(toggled),
        )])
        .into()
}

/// The Subagents card of the selected profile: the presets it may start
/// (`child_profiles`), its app's own subagents (`native_subagents`) and
/// whether it manages its subagents through Swarm (`control = "tree"`).
fn subagents_card(
    form: SubagentsForm,
    words: &dyn Fn(&str) -> (String, String),
    harness: &str,
    error: Option<(&str, &str)>,
    busy: bool,
    actions: &ProfilesActions,
) -> View {
    let error_for = |key: &str| {
        error
            .filter(|(field, _)| *field == key)
            .map(|(_, words)| KeyedView::new(format!("error-{key}"), error_note(words)))
    };
    let mut rows: Vec<KeyedView> = Vec::new();

    let mut start: Vec<KeyedView> = vec![KeyedView::new(
        "title",
        crate::controls::setting_row(
            "Can start",
            "Presets this one may start as Swarm subagents.",
            None,
        ),
    )];
    match form.children {
        None => start.push(KeyedView::new(
            "complex",
            small("Complex value: edit it as TOML"),
        )),
        Some(children) if children.is_empty() => {
            start.push(KeyedView::new("none", small("No other presets yet.")))
        }
        Some(children) => {
            for ((child, checked), toggled) in children.into_iter().zip(&actions.child_toggled) {
                start.push(KeyedView::new(
                    format!("child:{child}:{checked}"),
                    CheckBox::new()
                        .is_checked(checked)
                        .is_enabled(!busy)
                        .min_width(0.0)
                        .automation_name(format!("Can start {child}"))
                        .on_is_checked_changed(crate::views::check_changes(toggled.clone()))
                        .content(
                            StackPanel::new()
                                .orientation(Orientation::Horizontal)
                                .spacing(tokens::spacing::SM)
                                .children((
                                    crate::controls::label(&words(&child).0),
                                    crate::controls::secondary(child.clone())
                                        .vertical_alignment(VerticalAlignment::Center),
                                )),
                        ),
                ));
            }
        }
    }
    start.extend(error_for("child_profiles"));
    rows.push(KeyedView::new(
        "children",
        StackPanel::new()
            .margin(Thickness::new(0.0, 0.0, 0.0, tokens::spacing::SM))
            .keyed_children(start),
    ));

    let native_note = if form.native_can_deny.is_none() {
        "Native subagent policy is unavailable from Swarm.".to_owned()
    } else if form.native_can_deny == Some(false) && form.native_allowed {
        format!("Allowed: {harness} has no per-session way to turn off its own native subagents.")
    } else if form.native_can_deny == Some(false) {
        format!(
            "Off: {harness} cannot disable native subagents, so launch will be refused. Turn this on to allow them."
        )
    } else if form.native_allowed {
        format!("Allowed: {harness} may start its own subagents too.")
    } else {
        "Off: it delegates only through Swarm subagents.".to_owned()
    };
    let mut native = vec![KeyedView::new(
        "row",
        crate::controls::setting_row(
            "The agent app's own subagents",
            &native_note,
            switch(
                "native",
                form.native_allowed,
                !busy
                    && form
                        .native_can_deny
                        .is_some_and(|can_deny| !form.native_allowed || can_deny),
                "The agent app's own subagents".to_owned(),
                actions.native_toggled.clone(),
            ),
        ),
    )];
    native.extend(error_for("native_subagents"));
    rows.push(KeyedView::new(
        "native",
        StackPanel::new().keyed_children(native),
    ));

    let control_row: View = match form.control.as_deref() {
        None => crate::controls::setting_row(
            "Manages its subagents through Swarm",
            "Complex value: edit it as TOML",
            None,
        ),
        Some(control) => crate::controls::setting_row(
            "Manages its subagents through Swarm",
            match control {
                "self" => "Off: its Agents act on themselves only.",
                "project" => {
                    "On, for the whole project (set as TOML): it can steer every Agent of its project."
                }
                _ => "On: its Agents can steer, wait for and stop the subagents they start.",
            },
            switch(
                "control",
                control != "self",
                !busy,
                "Manages its subagents through Swarm".to_owned(),
                actions.control_toggled.clone(),
            ),
        ),
    };
    let mut control = vec![KeyedView::new("row", control_row)];
    control.extend(error_for("control"));
    rows.push(KeyedView::new(
        "control",
        StackPanel::new().keyed_children(control),
    ));
    crate::controls::settings_rows(rows).into()
}

/// Models and profiles: one 32-DIP row per profile, the selected profile's
/// form (a 200-DIP label column; dropdowns sized for their values, text the
/// full width), and the full TOML source on request. Form and source edit
/// one draft.
pub fn profiles_screen(data: ProfilesData<'_>, actions: ProfilesActions) -> View {
    let names = profiles::profile_names(data.draft);
    // A form row with the reason its last change was refused under it,
    // in one card row (no divider between them).
    let with_error = |key: &str, row: View| -> View {
        match data.field_error.filter(|(field, _)| *field == key) {
            Some((_, words)) => StackPanel::new()
                .children((
                    row,
                    crate::controls::help(words.to_owned()).foreground(ThemeBrush::SystemCritical),
                ))
                .into(),
            None => row,
        }
    };
    let subagents = data
        .selected
        .filter(|_| data.editable)
        .zip(data.subagents)
        .map(|(_, form)| {
            subagents_card(
                form,
                data.words,
                data.harness.unwrap_or("The agent app"),
                data.field_error,
                data.busy,
                &actions,
            )
        });
    let new_preset = data.editable.then(|| {
        let harnesses: Vec<String> = crate::picker::HARNESSES
            .iter()
            .map(|code| crate::picker::harness_label(code).to_owned())
            .collect();
        let rows = vec![KeyedView::new(
            "new",
            with_error(
                profiles::NEW_PRESET_ROW,
                crate::controls::form_row(
                    "New preset",
                    Grid::new()
                        .columns([GridLength::STAR, GridLength::Auto])
                        .column_spacing(tokens::spacing::SM)
                        .children((
                            crate::controls::field()
                                .text(data.new_name)
                                .placeholder_text("New preset name")
                                .automation_name("New preset name")
                                .on_text_changed(crate::views::text_edits(
                                    actions.new_name_changed.clone(),
                                )),
                            Grid::new()
                                .grid_column(1)
                                .keyed_children(vec![KeyedView::new(
                                    format!("harness:{}", data.new_harness),
                                    crate::controls::enum_width(ComboBox::new())
                                        .items_source(harnesses)
                                        .selected_index(data.new_harness)
                                        .is_enabled(!data.busy)
                                        .automation_name("New preset agent app")
                                        .on_selection_changed(actions.new_harness_picked.clone()),
                                )]),
                        ))
                        .into(),
                    Some(
                        crate::controls::outlined()
                            .is_enabled(!data.busy)
                            .automation_name("Create preset")
                            .on_click(actions.create.clone())
                            .content(crate::controls::label("Create"))
                            .into(),
                    ),
                ),
            ),
        )];
        crate::controls::settings_card(rows)
    });
    let mut form: Vec<KeyedView> = Vec::new();
    if let Some(name) = data.selected.filter(|_| data.editable) {
        if let Some(error) = data
            .summaries
            .iter()
            .find(|profile| profile.name == name)
            .and_then(|profile| profile.error.as_deref())
        {
            form.push(KeyedView::new(
                "error",
                error_note(format!("Cannot launch now: {error}")),
            ));
        } else if let Some(issue) = data.command_issue {
            form.push(KeyedView::new(
                "error",
                error_note(
                    format!(
                        "Executable is missing at {}. Omit cmd in the profile source to follow the installed version.",
                        issue.configured_cmd
                    ),
                ),
            ));
        }
        if let Some(harness) = data.harness {
            form.push(KeyedView::new(
                "field-harness",
                with_error(
                    "harness",
                    crate::controls::form_row(
                        "Agent app",
                        crate::controls::body(harness.to_owned())
                            .automation_name(format!("Profile agent app: {harness}"))
                            .into(),
                        None,
                    ),
                ),
            ));
        }
        if let Some(model) = data.model {
            form.push(KeyedView::new(
                "field-model",
                with_error("model", crate::controls::form_row("Model", model, None)),
            ));
        }
        if data.fields.is_none() && data.harness.is_some() {
            form.push(KeyedView::new(
                "profile-options-unavailable",
                small("Harness profile options are unavailable from Swarm."),
            ));
        }
        for (index, field) in data
            .fields
            .as_deref()
            .unwrap_or_default()
            .iter()
            .enumerate()
        {
            let key = field.key.as_str();
            // Only plain strings round-trip through the form; anything else
            // is edited in the source so its value cannot change.
            let control: View = match (
                profiles::field(data.draft, name, key),
                actions.choice_picked.get(index).cloned(),
            ) {
                (profiles::Field::Complex, _) | (_, None) => {
                    small("Complex value: edit it as TOML").into()
                }
                (current, Some(picked)) => {
                    let value = match current {
                        profiles::Field::Simple(value) => Some(value),
                        _ => None,
                    };
                    let choices = profiles::choices(&field.values, value.as_deref());
                    let selected = value
                        .as_deref()
                        .and_then(|value| choices.iter().position(|choice| choice == value))
                        .unwrap_or(0);
                    // A dropdown sized for its values. WinUI drops a
                    // ComboBox's selection when its items change, so the
                    // choices key the control.
                    Grid::new()
                        .keyed_children(vec![KeyedView::new(
                            format!("{}\u{1f}{selected}", choices.join("\u{1f}")),
                            crate::controls::enum_width(ComboBox::new())
                                .items_source(
                                    choices
                                        .iter()
                                        .map(|value| choice_words(value))
                                        .collect::<Vec<_>>(),
                                )
                                .selected_index(selected)
                                .is_enabled(!data.busy)
                                .automation_name(format!("Profile {}", field.label))
                                .on_selection_changed(picked),
                        )])
                        .into()
                }
            };
            form.push(KeyedView::new(
                format!("field-{key}"),
                with_error(key, crate::controls::form_row(&field.label, control, None)),
            ));
        }
        form.push(KeyedView::new(
            "duplicate",
            with_error(
                profiles::DUPLICATE_ROW,
                crate::controls::form_row(
                    "Duplicate as",
                    crate::controls::field()
                        .text(data.duplicate_name)
                        .placeholder_text("New preset name")
                        .automation_name("Duplicate as")
                        .on_text_changed(crate::views::text_edits(actions.duplicate_name_changed))
                        .into(),
                    Some(
                        crate::controls::outlined()
                            .is_enabled(!data.busy)
                            .automation_name("Duplicate preset")
                            .on_click(actions.duplicate)
                            .content(crate::controls::label("Duplicate"))
                            .into(),
                    ),
                ),
            ),
        ));
    }
    let state = if !data.file_valid {
        format!(
            "The saved settings do not parse: {}. New tasks cannot start until it is fixed.",
            data.file_error.unwrap_or("unparseable")
        )
    } else if !data.editable {
        format!("Not editable: {}", data.reason.unwrap_or("not editable"))
    } else {
        String::new()
    };
    let toggle = crate::controls::text_button()
        .horizontal_alignment(HorizontalAlignment::Left)
        .automation_name(if data.source_open {
            "Hide the TOML source"
        } else {
            "Edit as TOML"
        })
        .on_click(actions.toggle_source)
        .content(crate::controls::label(if data.source_open {
            "Hide TOML"
        } else {
            "Edit as TOML"
        }));
    let source: Option<View> = data.source_open.then(|| {
        crate::controls::field()
            .text(data.view)
            .accepts_return(true)
            .text_wrapping(TextWrapping::NoWrap)
            .is_enabled(data.editable && !data.busy)
            .automation_name("Profile source")
            .min_height(tokens::layout::SOURCE_MIN_HEIGHT)
            .max_height(tokens::layout::SOURCE_MAX_HEIGHT)
            .on_text_changed(crate::views::text_edits(actions.draft_changed))
            .into()
    });
    // The open preset holds its form.
    let mut opened = (!form.is_empty()).then(|| {
        let mut parts = vec![KeyedView::new("form", crate::controls::settings_rows(form))];
        if let Some(subagents) = subagents {
            parts.push(KeyedView::new(
                "subagents-title",
                crate::controls::card_title("Subagents"),
            ));
            parts.push(KeyedView::new("subagents", subagents));
        }
        StackPanel::new()
            .spacing(tokens::spacing::SM)
            .keyed_children(parts)
    });
    let rows: Vec<KeyedView> = names
        .iter()
        .filter(|name| !profiles::test_leftover(name))
        .map(|name| {
            let open = data.selected == Some(name.as_str());
            let (title, line) = (data.words)(name);
            let select = actions.select.clone();
            let owner = name.clone();
            let mut card = Expander::new()
                .horizontal_alignment(HorizontalAlignment::Stretch)
                .horizontal_content_alignment(HorizontalAlignment::Stretch)
                .automation_name(format!("{title}, {line}"))
                .is_expanded(open)
                .on_is_expanded_changed(move |now: bool| {
                    // Opening another preset closes this one by itself.
                    if now != open {
                        select.call(now.then(|| owner.clone()));
                    }
                })
                .header(
                    StackPanel::new()
                        .margin(Thickness::xy(0.0, tokens::spacing::SM))
                        .children((
                            crate::controls::body(title),
                            crate::controls::secondary(line)
                                .text_trimming(TextTrimming::CharacterEllipsis),
                        )),
                );
            if open && let Some(form) = opened.take() {
                card = card.content(form);
            }
            KeyedView::new(name.clone(), card)
        })
        .collect();
    // Only shown parts take a place, so no empty child adds a gap.
    let mut parts = vec![if rows.is_empty() {
        KeyedView::new(
            "none",
            small(if data.editable {
                "No presets yet: create one below."
            } else {
                "Presets cannot be shown."
            }),
        )
    } else {
        KeyedView::new(
            "profiles",
            StackPanel::new()
                .spacing(tokens::spacing::XS)
                .keyed_children(rows),
        )
    }];
    if let Some(new_preset) = new_preset {
        parts.push(KeyedView::new("new-preset", new_preset));
    }
    if !state.is_empty() {
        parts.push(KeyedView::new("state", small(state)));
    }
    parts.push(KeyedView::new("toggle", toggle));
    if let Some(source) = source {
        parts.push(KeyedView::new("source", source));
    }
    if !data.status.is_empty() {
        parts.push(KeyedView::new("status", small(data.status.to_owned())));
    }
    StackPanel::new()
        .spacing(tokens::spacing::MD)
        .keyed_children(parts)
        .into()
}

/// A daemon time (epoch ms) on this computer's clock: "00:06:45" for a
/// time today, "2026-11-18 02:00" for another day.
pub fn local_time(ms: i64) -> String {
    local_time_on(ms, ZonedDateTime::now().date())
}

fn local_time_on(ms: i64, today: jiff::civil::Date) -> String {
    let Some(at) = crate::monitor::local_zoned(ms) else {
        return "an unreadable time".to_owned();
    };
    let format = if at.date() == today {
        "%H:%M:%S"
    } else {
        "%Y-%m-%d %H:%M"
    };
    at.strftime(format).to_string()
}

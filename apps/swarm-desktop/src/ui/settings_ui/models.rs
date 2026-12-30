use super::*;
use crate::picker::{Maker, ModelRow, Way};

/// Rows of one maker shown before the search has to find the rest.
const MAKER_ROWS: usize = 60;

impl DesktopApp {
    /// Presets: form changes save at once; the TOML source, while open or
    /// holding typed changes, keeps Save, Validate and Discard for the whole
    /// draft.
    pub(super) fn presets_page(&self, context: &mut ViewContext<Self>) -> View {
        let raw = !self.autosaves(Page::Presets);
        let dirty = self.editor.draft != self.editor.base;
        let save = raw.then(|| self.save_bar(Page::Presets, dirty, context));
        StackPanel::new()
            .spacing(tokens::spacing::MD)
            .keyed_children(crate::views::slots([
                Some(self.profiles_view(context)),
                save,
            ]))
            .into()
    }

    /// Which models the selector offers: one row per model under its maker,
    /// with the way to reach it where there is more than one.
    pub(super) fn models_page(&self, context: &mut ViewContext<Self>) -> View {
        let query = self.launch.manage_query.trim();
        let mut items = vec![
            KeyedView::new(
                "about",
                page_ui::quiet("Switched on models are offered when you start or change a chat."),
            ),
            KeyedView::new(
                "search",
                AutoSuggestBox::new()
                    .text(&self.launch.manage_query)
                    .placeholder_text("Search models")
                    .automation_name("Search models")
                    .query_icon(Symbol::Find)
                    .on_text_changed(crate::views::text_edits(
                        context.callback(|text| Message::Launch(LaunchMsg::ManageQuery(text))),
                    )),
            ),
        ];
        if query.is_empty()
            && let Some(local) = self.local_models(context)
        {
            items.push(KeyedView::new("local", local));
        }
        let reply = match self.launch.catalog.as_ref() {
            Some(Ok(reply)) => reply,
            Some(Err(error)) => {
                items.push(KeyedView::new(
                    "error",
                    page_ui::error_line(format!("The models could not be read: {error}")),
                ));
                return column(items);
            }
            None => {
                items.push(KeyedView::new(
                    "reading",
                    ProgressBar::new().is_indeterminate(true),
                ));
                return column(items);
            }
        };
        let makers = crate::picker::makers(reply, &self.prefs, query);
        if makers.is_empty() {
            items.push(KeyedView::new("none", page_ui::quiet("No model matches.")));
        }
        let cards = makers
            .into_iter()
            .map(|maker| KeyedView::new(maker.name.clone(), self.maker_card(maker, context)))
            .collect::<Vec<_>>();
        items.push(KeyedView::new(
            "makers",
            StackPanel::new()
                .spacing(tokens::spacing::XS)
                .keyed_children(cards),
        ));
        if query.is_empty() {
            items.push(KeyedView::new(
                "services-title",
                page_ui::group_heading("Services"),
            ));
            let rows = crate::picker::services(reply, &self.prefs)
                .into_iter()
                .map(|(harness, provider, name, count, shown)| {
                    let key = format!("{harness}/{provider}");
                    let toggle = {
                        let key = key.clone();
                        context.callback(move |on: bool| {
                            Message::Launch(LaunchMsg::ManageGroup(key.clone(), on))
                        })
                    };
                    let models = if count == 1 { "model" } else { "models" };
                    KeyedView::new(
                        key,
                        controls::setting_row(
                            &name,
                            &format!("{count} {models}"),
                            View::from(show_switch(&name, shown, toggle)),
                        ),
                    )
                })
                .collect();
            items.push(KeyedView::new("services", controls::settings_card(rows)));
            let missing: Vec<&str> = reply
                .harnesses
                .iter()
                .filter(|entry| !entry.installed)
                .map(|entry| crate::picker::harness_label(&entry.harness))
                .collect();
            if !missing.is_empty() {
                items.push(KeyedView::new(
                    "missing",
                    page_ui::quiet(format!("Not installed: {}", missing.join(", "))),
                ));
            }
        }
        column(items)
    }

    /// A maker's models; folded where its own app is missing or signed out.
    fn maker_card(&self, maker: Maker, context: &mut ViewContext<Self>) -> View {
        let folded = maker
            .own_app
            .as_deref()
            .is_none_or(|harness| self.signed_out(harness));
        let key = format!("maker:{}", maker.name);
        let searching = !self.launch.manage_query.trim().is_empty();
        let open = searching || folded == self.prefs.group_collapsed(&key);
        let shown = |row: &ModelRow| row.ways.iter().any(|way| way.visible);
        let on = maker.models.iter().filter(|row| shown(row)).count();
        let note = format!("{on} of {} on", maker.models.len());
        let mut card = Expander::new()
            .horizontal_alignment(HorizontalAlignment::Stretch)
            .horizontal_content_alignment(HorizontalAlignment::Stretch)
            .automation_name(format!("{}, {note}", maker.name))
            .is_expanded(open)
            .on_is_expanded_changed(context.callback(move |open: bool| {
                if searching {
                    Message::Shell(ShellMsg::Now(now_ui::NowMsg::Nothing))
                } else {
                    Message::Launch(LaunchMsg::MakerFolded(key.clone(), open == folded))
                }
            }))
            .header(now_ui::ends_line(
                controls::text(maker.name, tokens::text::EMPHASIZED),
                controls::secondary(note),
            ));
        if open {
            let rows = if maker.own > 0 && !searching {
                maker.own
            } else {
                MAKER_ROWS
            };
            let more = maker.models.len().saturating_sub(rows);
            let mut rows: Vec<KeyedView> = maker
                .models
                .into_iter()
                .take(rows)
                .map(|row| KeyedView::new(row.title.clone(), model_row(row, context)))
                .collect();
            if more > 0 {
                rows.push(KeyedView::new(
                    "more",
                    page_ui::quiet(if maker.own > 0 && !searching {
                        format!("{more} more through other services. Search to find one.")
                    } else {
                        format!("{more} more. Search to find one.")
                    }),
                ));
            }
            card = card.content(
                StackPanel::new()
                    .spacing(tokens::spacing::SM)
                    .keyed_children(rows),
            );
        }
        card.into()
    }
}

fn column(items: Vec<KeyedView>) -> View {
    StackPanel::new()
        .spacing(tokens::spacing::MD)
        .keyed_children(items)
        .into()
}

fn show_switch(name: &str, on: bool, toggled: Callback<bool>) -> ToggleSwitch {
    ToggleSwitch::new()
        .is_on(on)
        .on_content("")
        .off_content("")
        .min_width(0.0)
        .vertical_alignment(VerticalAlignment::Center)
        .automation_name(format!("Offer {name}"))
        .on_toggled(toggled)
}

/// A model: its name over its id, the way to it and its switch.
fn model_row(row: ModelRow, context: &mut ViewContext<DesktopApp>) -> View {
    let ways = Rc::new(row.ways);
    let shown: Vec<usize> = (0..ways.len()).filter(|at| ways[*at].visible).collect();
    let id = ways[shown.first().copied().unwrap_or(0)].id.clone();
    let choose = |ways: &Rc<Vec<Way>>, pick: &dyn Fn(usize) -> bool| {
        let ways = ways.iter().enumerate();
        let ways = ways.map(|(at, way)| (way.clone(), pick(at))).collect();
        Message::Launch(LaunchMsg::ManageWays(ways))
    };
    let mut cells = vec![
        KeyedView::new(
            "name",
            StackPanel::new()
                .vertical_alignment(VerticalAlignment::Center)
                .children((
                    controls::body(row.title.clone())
                        .text_trimming(TextTrimming::CharacterEllipsis),
                    controls::secondary(id).text_trimming(TextTrimming::CharacterEllipsis),
                )),
        ),
        KeyedView::new("switch", {
            let ways = ways.clone();
            show_switch(
                &row.title,
                !shown.is_empty(),
                context.callback(move |on: bool| choose(&ways, &|_| on)),
            )
            .grid_column(2)
        }),
    ];
    if ways.len() > 1 {
        let mut names = vec!["Any provider".to_owned()];
        names.extend(ways.iter().map(|way| way.label.clone()));
        let chosen = match shown.as_slice() {
            [one] => one + 1,
            _ => 0,
        };
        let ways = ways.clone();
        cells.push(KeyedView::new(
            format!("way:{chosen}"),
            ComboBox::new()
                .grid_column(1)
                .width(tokens::layout::WAY_WIDTH)
                .vertical_alignment(VerticalAlignment::Center)
                .items_source(names)
                .selected_index(chosen)
                .is_enabled(!shown.is_empty())
                .automation_name(format!("How to reach {}", row.title))
                .on_selection_changed(context.callback(move |index: Option<usize>| match index {
                    Some(index) if index != chosen => {
                        choose(&ways, &|at| index == 0 || at + 1 == index)
                    }
                    _ => Message::Shell(ShellMsg::Now(now_ui::NowMsg::Nothing)),
                })),
        ));
    }
    Grid::new()
        .min_height(tokens::height::TWO_LINE_ROW)
        .columns([GridLength::STAR, GridLength::Auto, GridLength::Auto])
        .column_spacing(tokens::spacing::MD)
        .keyed_children(cells)
        .into()
}

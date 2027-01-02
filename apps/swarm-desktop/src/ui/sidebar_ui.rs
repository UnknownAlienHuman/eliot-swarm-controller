//! The window's frame: the WinUI `TitleBar` (Back, the pane toggle and the
//! search) over a `NavigationView`. The pane lists the places, the projects
//! with something in them and, at its foot, the limits of the week; in
//! Settings it lists the Settings pages instead. A narrow window folds the
//! pane to its icons.

use super::now_ui::ends_line;
use super::page_ui::Place;
use super::*;

const NEW_TASK: &str = "new-task";
const NOW: &str = "now";
const NEEDS: &str = "needs";
const FINISHED: &str = "finished";
const AUTOMATIONS: &str = "automations";
const SETTINGS: &str = "settings";
const PROJECT: &str = "project:";
const PAGE: &str = "page:";
/// The automation id of the search in the title bar.
pub(super) const SEARCH_ID: &str = "eliot-search";

/// One pane item: its name, and its count in an `InfoBadge`. Reactor 0.101
/// has no `NavigationViewItem.InfoBadge`, so the badge is in the content.
fn item(tag: &str, glyph: &str, name: &str, count: usize, selected: bool) -> NavigationViewItem {
    let badge = (count > 0).then(|| {
        InfoBadge::new()
            .value(i32::try_from(count).unwrap_or(i32::MAX))
            .grid_column(1)
            .vertical_alignment(VerticalAlignment::Center)
            .into()
    });
    let spoken = if count > 0 {
        format!("{name}, {count}")
    } else {
        name.to_owned()
    };
    let name: View = TextBlock::new()
        .text(name)
        .text_trimming(TextTrimming::CharacterEllipsis)
        .vertical_alignment(VerticalAlignment::Center)
        .into();
    NavigationViewItem::new()
        .tag(tag)
        .automation_name(spoken)
        .is_selected(selected)
        .icon(Icon::font(glyph))
        .content(
            Grid::new()
                .columns([GridLength::STAR, GridLength::Auto])
                .column_spacing(tokens::spacing::SM)
                .keyed_children(crate::views::slots([Some(name), badge])),
        )
}

impl DesktopApp {
    /// The selected pane item.
    fn nav_tag(&self) -> String {
        match self.main {
            Main::Now => NOW.to_owned(),
            Main::Inbox => NEEDS.to_owned(),
            Main::Finished => FINISHED.to_owned(),
            Main::Automations => AUTOMATIONS.to_owned(),
            Main::Project => format!("{PROJECT}{}", self.project.key),
            Main::Settings => format!("{PAGE}{}", self.settings_page.label()),
            Main::Conversation if self.selected_agent_id().is_none() => NEW_TASK.to_owned(),
            Main::Conversation | Main::Task => String::new(),
        }
    }

    pub(super) fn nav_chosen(&mut self, tag: &str, context: &ComponentContext<Self>) {
        // The view reports the item a render selected, too.
        if tag == self.nav_tag() {
            return;
        }
        self.keeps_keyboard = !matches!(tag, NEW_TASK | SETTINGS);
        match tag {
            NEW_TASK => self.new_task(context),
            NOW => self.open_place(Place::Now, context),
            NEEDS => self.open_place(Place::Inbox, context),
            FINISHED => self.open_place(Place::Finished, context),
            AUTOMATIONS => self.open_place(Place::Automations, context),
            SETTINGS => self.shell_update(ShellMsg::SettingsOpened, context),
            _ => {
                if let Some(key) = tag.strip_prefix(PROJECT) {
                    self.open_project(key, context);
                } else if let Some(page) =
                    tag.strip_prefix(PAGE).and_then(settings_ui::Page::of_label)
                {
                    self.settings_update(SettingsMsg::PageSelected(page), context);
                }
            }
        }
    }

    /// The projects with work of the last week, by the owner's name for them.
    fn nav_projects(&self) -> Vec<(String, String)> {
        let mut projects: Vec<(String, String)> = self
            .nav
            .projects
            .iter()
            .filter(|project| !project.missing && self.has_work(&project.id, project.publishes))
            .map(|project| {
                let key = nav::group_key(Some(&project.id));
                let name = self
                    .prefs
                    .display_name(&format!("project:{key}"))
                    .map_or_else(|| self.place_title(&project.workspace), str::to_owned);
                (key, name)
            })
            .collect();
        projects.sort_by_key(|(_, name)| name.to_lowercase());
        projects
    }

    fn nav_items(&self) -> Vec<KeyedView> {
        let chosen = self.nav_tag();
        let place = |tag: &'static str, glyph: &str, name: &str, count: usize| {
            KeyedView::new(tag, item(tag, glyph, name, count, chosen == tag))
        };
        if self.main == Main::Settings {
            return self
                .settings_pages()
                .into_iter()
                .map(|(page, name)| {
                    let tag = format!("{PAGE}{}", page.label());
                    let shown = chosen == tag && name == page.label();
                    KeyedView::new(
                        format!("{tag}:{name}"),
                        item(&tag, page.glyph(), name, 0, shown),
                    )
                })
                .collect();
        }
        let (working, needs) = self.now_counts();
        let mut items = vec![
            place(NEW_TASK, controls::glyph::NEW_TASK, "New task", 0),
            place(NOW, controls::glyph::RESUME, "Now", working),
            place(NEEDS, controls::glyph::ATTENTION, "Needs you", needs),
            place(FINISHED, controls::glyph::CHECK, "Finished", 0),
            place(AUTOMATIONS, controls::glyph::AUTOMATION, "Automations", 0),
        ];
        items.extend(self.nav_projects().into_iter().map(|(key, name)| {
            let tag = format!("{PROJECT}{key}");
            let selected = chosen == tag;
            KeyedView::new(
                tag.clone(),
                item(&tag, controls::glyph::FOLDER, &name, 0, selected),
            )
        }));
        items
    }

    /// The week's limit of each maker that reports one; a press shows all.
    fn nav_limits(&self, context: &mut ViewContext<Self>) -> Option<View> {
        let now = crate::handoff::now_ms();
        let bars: Vec<KeyedView> = crate::picker::HARNESSES
            .iter()
            .filter_map(|harness| {
                let read = self.settings.quotas.get(*harness)?.as_ref().ok()?;
                let window = crate::quota::windows(read).into_iter().next()?;
                let name = crate::picker::harness_label(harness);
                let left = format!("{}% left", window.remaining);
                let remaining = window.remaining as f64;
                let resets = window
                    .resets_at_ms
                    .map(|at| format!(", resets {}", usage_ui::clock(at, now)))
                    .unwrap_or_default();
                let bar = StackPanel::new()
                    .spacing(tokens::spacing::XS)
                    .children((
                        ends_line(controls::secondary(name), controls::secondary(left.clone())),
                        ProgressBar::new()
                            .maximum(100.0)
                            .value(remaining)
                            .show_error(remaining < controls::QUOTA_LOW),
                    ))
                    .tooltip(format!("{name}, {}: {left}{resets}", window.name()));
                Some(KeyedView::new(*harness, bar))
            })
            .collect();
        (!bars.is_empty()).then(|| {
            controls::text_button()
                .margin(Thickness::xy(tokens::spacing::XS, 0.0))
                .padding(Thickness::xy(tokens::spacing::INSET, tokens::spacing::SM))
                .horizontal_alignment(HorizontalAlignment::Stretch)
                .horizontal_content_alignment(HorizontalAlignment::Stretch)
                .automation_name("Limits of the week")
                .on_click(context.message(Message::Shell(ShellMsg::SettingsPage(
                    settings_ui::Page::Usage,
                ))))
                .content(
                    StackPanel::new()
                        .spacing(tokens::spacing::INSET)
                        .keyed_children(bars),
                )
                .into()
        })
    }

    /// The title bar and the navigation around the page.
    pub(super) fn frame(&self, page: View, context: &mut ViewContext<Self>) -> View {
        let settings = self.main == Main::Settings;
        let (text, hint, found) = if settings {
            (&self.settings.query, "Search settings", Vec::new())
        } else {
            let search = &self.nav.search;
            let found = search.results.iter().map(|(label, _)| label.clone());
            (&search.text, "Search chats (Ctrl+K)", found.collect())
        };
        let search = AutoSuggestBox::new()
            .element_ref(&self.nav.search_ref)
            .width(tokens::layout::SEARCH_WIDTH)
            .placeholder_text(hint)
            .text(text)
            .items_source(found)
            .query_icon(Symbol::Find)
            .on_text_changed(crate::views::text_edits(
                context.callback(|text| Message::Shell(ShellMsg::SearchChanged(text))),
            ))
            .on_suggestion_chosen(crate::views::text_edits(
                context.callback(|label| Message::Shell(ShellMsg::SearchChosen(label))),
            ))
            .automation_name(hint);
        // The window leaves the search on Esc; the box would write its last
        // query back.
        let search = Border::new()
            .automation_id(SEARCH_ID)
            .on_preview_key_down(RoutedCallback::new(|info: KeyEventInfo| {
                info.key == VirtualKey::ESCAPE
            }))
            .content(search);
        let bar = TitleBar::new()
            .preferred_height(WindowTitleBarHeight::Tall)
            .title("Eliot Swarm")
            .is_back_button_visible(true)
            .is_back_button_enabled(settings || self.nav.history.can_back())
            .is_pane_toggle_button_visible(true)
            .on_back_requested(context.message(Message::Shell(if settings {
                ShellMsg::SettingsClosed
            } else {
                ShellMsg::Back
            })))
            .on_pane_toggle_requested(context.message(Message::Shell(ShellMsg::SidebarToggled)))
            // A box of its own for each place: its inner field keeps the
            // name it was made with.
            .content(Grid::new().keyed_children([KeyedView::new(hint, search)]));
        let mut view = NavigationView::new()
            .grid_row(1)
            .pane_display_mode(if self.layout.class == split_ui::SizeClass::Compact {
                NavigationViewPaneDisplayMode::LeftCompact
            } else {
                NavigationViewPaneDisplayMode::Left
            })
            .is_pane_toggle_button_visible(false)
            .is_back_button_visible(NavigationViewBackButtonVisible::Collapsed)
            .is_settings_visible(false)
            .always_show_header(false)
            .open_pane_length(self.panel_widths().sidebar)
            .is_pane_open(self.nav.pane_open)
            .on_is_pane_open_changed(
                context.callback(|open| Message::Shell(ShellMsg::PaneOpened(open))),
            )
            .on_selected_tag_changed(context.callback(|tag: Option<Rc<str>>| {
                Message::Shell(ShellMsg::NavChosen(
                    tag.map_or_else(String::new, |tag| tag.to_string()),
                ))
            }))
            .keyed_menu_items(self.nav_items())
            .content(page);
        if !settings {
            view = view.keyed_footer_menu_items([KeyedView::new(
                SETTINGS,
                item(SETTINGS, controls::glyph::SETTINGS, "Settings", 0, false),
            )]);
            if let Some(limits) = self.nav_limits(context).filter(|_| self.nav.pane_open) {
                view = view.pane_footer(limits);
            }
        }
        Grid::new()
            .rows([GridLength::Auto, GridLength::STAR])
            .children((bar, view))
            .into()
    }
}

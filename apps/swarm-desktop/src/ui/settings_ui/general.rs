use super::*;

impl DesktopApp {
    /// General: Appearance (System, Light or Dark; High Contrast follows
    /// Windows), then Start and work (what the window opens with, the
    /// default access of new tasks), each saved the moment it is chosen
    /// (`[desktop]` through the preferences writer).
    pub(super) fn general_page(&self, context: &mut ViewContext<Self>) -> View {
        let theme = ThemeChoice::ALL
            .iter()
            .position(|choice| *choice == self.prefs.theme);
        let theme_labels: Vec<String> = ThemeChoice::ALL
            .iter()
            .map(|choice| choice.label().to_owned())
            .collect();
        let shown_theme = self.prefs.theme;
        let theme_picker = Grid::new().keyed_children(vec![KeyedView::new(
            format!("theme:{theme:?}"),
            ComboBox::new()
                .width(tokens::page::SETTINGS_CONTROL)
                .items_source(theme_labels)
                .selected_index(theme)
                .automation_name("Theme")
                // The list reports the value it shows when it is built: the
                // window saves only a change.
                .on_selection_changed(context.callback(move |index: Option<usize>| {
                    Message::Shell(ShellMsg::ThemeChosen(
                        index
                            .and_then(|index| ThemeChoice::ALL.get(index).copied())
                            .unwrap_or(shown_theme),
                    ))
                })),
        )]);
        let startup = Startup::ALL
            .iter()
            .position(|startup| *startup == self.prefs.startup);
        let startup_labels: Vec<String> = Startup::ALL
            .iter()
            .map(|startup| startup.label().to_owned())
            .collect();
        let shown_startup = self.prefs.startup;
        let startup_picker = Grid::new().keyed_children(vec![KeyedView::new(
            format!("startup:{startup:?}"),
            ComboBox::new()
                .width(tokens::page::SETTINGS_CONTROL)
                .items_source(startup_labels)
                .selected_index(startup)
                .automation_name("On startup")
                // No selection is the value shown, never New task.
                .on_selection_changed(context.callback(move |index: Option<usize>| {
                    Message::Shell(ShellMsg::StartupChosen(
                        index
                            .and_then(|index| Startup::ALL.get(index).copied())
                            .unwrap_or(shown_startup),
                    ))
                })),
        )]);
        let shown = self.prefs.last_access.unwrap_or(Access::Ask);
        let access = Access::ALL.iter().position(|access| *access == shown);
        let access_labels: Vec<String> = Access::ALL
            .iter()
            .map(|access| access.label().to_owned())
            .collect();
        let access_picker = Grid::new().keyed_children(vec![KeyedView::new(
            format!("access:{}", shown.wire()),
            ComboBox::new()
                .width(tokens::page::SETTINGS_CONTROL)
                .items_source(access_labels)
                .selected_index(access)
                .automation_name("Default access for new tasks")
                .on_selection_changed(
                    context.callback(|index| Message::Settings(SettingsMsg::AccessChosen(index))),
                ),
        )]);
        let widths = self.panel_widths();
        let logon_row = {
            let label = "Start Swarm when Windows starts";
            let (state, loading) = (self.settings.logon, self.settings.logon_busy);
            let switch = ToggleSwitch::new()
                .is_on(state.unwrap_or(false))
                .is_enabled(state.is_some() && !loading && !self.close_busy)
                .automation_name(label)
                .on_toggled(
                    context.callback(move |on| Message::Settings(SettingsMsg::Logon(Some(on)))),
                );
            let help = "Keep Swarm running in the background after the window closes";
            let note = self.settings.logon_error.as_deref().unwrap_or(help);
            let row = controls::setting_row(label, note, View::from(switch));
            KeyedView::new(format!("logon:{state:?}:{loading}"), row)
        };
        StackPanel::new()
            .spacing(tokens::spacing::SM)
            .children((
                controls::card_title("Appearance"),
                controls::settings_card(vec![
                    KeyedView::new(
                        "theme",
                        controls::setting_row(
                            "Theme",
                            "System follows Windows; High Contrast always does",
                            View::from(theme_picker),
                        ),
                    ),
                    KeyedView::new(
                        "panels",
                        controls::setting_row(
                            "Panel widths",
                            "How wide the navigation and the side pane are",
                            View::from(
                                StackPanel::new()
                                    .spacing(tokens::spacing::SM)
                                    .width(tokens::page::SETTINGS_CONTROL)
                                    .children((
                                        width_slider(context, widths, split_ui::Edge::Sidebar),
                                        width_slider(context, widths, split_ui::Edge::Pane),
                                        controls::outlined()
                                            .is_enabled(self.prefs.panels.is_some())
                                            .automation_name("Reset panel widths")
                                            .on_click(
                                                context
                                                    .message(Message::Shell(ShellMsg::PanelsReset)),
                                            )
                                            .content(controls::label("Reset panel widths")),
                                    )),
                            ),
                        ),
                    ),
                ]),
                controls::card_title("Start and work"),
                controls::settings_card(vec![
                    logon_row,
                    KeyedView::new(
                        "startup",
                        controls::setting_row(
                            "On startup",
                            "What the window opens with",
                            View::from(startup_picker),
                        ),
                    ),
                    KeyedView::new(
                        "access",
                        controls::setting_row(
                            "Default access",
                            "For new tasks",
                            View::from(access_picker),
                        ),
                    ),
                ]),
            ))
            .into()
    }
}

/// One panel's width as a native slider beside the handle on its edge:
/// UI Automation sets it through its RangeValue pattern and the keyboard
/// through the slider's own keys, where the handle offers neither a pattern
/// nor discoverable keys. It moves the panel live and saves like a handle.
fn width_slider(
    context: &mut ViewContext<DesktopApp>,
    widths: split_ui::PanelWidths,
    edge: split_ui::Edge,
) -> View {
    let (name, minimum, maximum, value) = match edge {
        split_ui::Edge::Sidebar => (
            "Sidebar width",
            tokens::layout::SIDEBAR_MIN_WIDTH,
            tokens::layout::SIDEBAR_MAX_WIDTH,
            widths.sidebar,
        ),
        split_ui::Edge::Pane => (
            "Pane width",
            tokens::layout::PANEL_MIN_WIDTH,
            tokens::layout::PANEL_MAX_WIDTH,
            widths.pane,
        ),
    };
    Slider::new()
        .minimum(minimum)
        .maximum(maximum)
        .value(value)
        .header(controls::label(name))
        .automation_name(name)
        .on_value_changed(context.callback(move |width: f64| {
            Message::Shell(ShellMsg::PanelsResized(widths.with(edge, width)))
        }))
        .into()
}

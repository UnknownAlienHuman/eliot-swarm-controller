use super::*;

impl DesktopApp {
    pub(super) fn routing_section(&self, context: &mut ViewContext<Self>) -> View {
        let mut groups: Vec<KeyedView> = Vec::new();
        // What Auto picks right now, from the saved policy.
        if let Some(Ok(decision)) = &self.launch.preview {
            let (headline, skipped) = model::decision_lines(decision);
            // "Right now Auto picks qwen-dev: …" or "Right now no profile
            // is available."
            let now = std::iter::once(match headline.strip_prefix("Routing picks ") {
                Some(pick) => format!("Right now Auto picks {pick}."),
                // On this page: point at the roles below, not at the page.
                None if decision.profile.is_none() && decision.skipped.is_empty() => {
                    "Add a profile to Default to use Auto.".to_owned()
                }
                None => {
                    let mut chars = headline.chars();
                    let first = chars.next().map(|c| c.to_lowercase().to_string());
                    format!("Right now {}{}.", first.unwrap_or_default(), chars.as_str())
                }
            })
            .chain(skipped)
            .collect::<Vec<_>>()
            .join("\n");
            groups.push(KeyedView::new(
                format!("now:{now}"),
                controls::body(now)
                    .automation_name("What Auto picks now")
                    .text_wrapping(TextWrapping::Wrap),
            ));
        }
        for role in model::routing_roles(&self.settings.routing) {
            let list = model::candidates(&self.settings.routing, &role);
            let headline = match role.as_str() {
                "default" => "Default",
                "simple" => "Simple",
                "heavy" => "Heavy",
                "manager" => "Manager",
                "review" => "Review",
                "worker" => "Worker",
                "audit" => "Audit",
                other => other,
            };
            let configured = self.settings.routing.get(&role).is_some();
            let supporting = match (role.as_str(), list.is_empty()) {
                ("default", true) => "No profiles: Auto cannot start tasks.",
                ("default", false) => "Auto launches and tasks without a class.",
                ("simple", _) => "Runs tasks marked simple.",
                ("heavy", _) => "Runs tasks marked heavy.",
                ("manager" | "review", true) if configured => "Tasks wait until you add a profile.",
                ("manager", true) => {
                    "Plans work and assigns subtasks. Not set: any model of the project may do it."
                }
                ("manager", false) => "Plans work and assigns subtasks.",
                ("review", true) => {
                    "Reviews and accepts work. Not set: any model of the project may do it."
                }
                ("review", false) => {
                    "Reviews, analyzes and accepts work. Tries another model family first."
                }
                (_, true) => "Add a profile to use this role.",
                (_, false) => "Launches that ask for this role.",
            };
            let reset = (configured && matches!(role.as_str(), "manager" | "review")).then(|| {
                controls::outlined()
                    .on_click(
                        context.message(Message::Settings(SettingsMsg::RoutingReset(role.clone()))),
                    )
                    .content(controls::label("Any model of the project"))
                    .into()
            });
            let mut rows: Vec<KeyedView> = Vec::new();
            let count = list.len();
            for (index, name) in list.iter().enumerate() {
                let first = index == 0;
                let last = index + 1 == count;
                let buttons = StackPanel::new()
                    .orientation(Orientation::Horizontal)
                    .children((
                        controls::icon_button()
                            .is_enabled(!first)
                            .automation_name(format!("Move {name} earlier in {role}"))
                            .on_click(context.message(Message::Settings(
                                SettingsMsg::RoutingMoved(role.clone(), index, true),
                            )))
                            .content(controls::icon(controls::glyph::ARROW_UP)),
                        controls::icon_button()
                            .is_enabled(!last)
                            .automation_name(format!("Move {name} later in {role}"))
                            .on_click(context.message(Message::Settings(
                                SettingsMsg::RoutingMoved(role.clone(), index, false),
                            )))
                            .content(controls::icon(controls::glyph::ARROW_DOWN)),
                        controls::icon_button()
                            .automation_name(format!("Remove {name} from {role}"))
                            .on_click(context.message(Message::Settings(
                                SettingsMsg::RoutingRemoved(role.clone(), index),
                            )))
                            .content(controls::icon(controls::glyph::CLOSE)),
                    ));
                rows.push(KeyedView::new(
                    format!("{role}:{index}:{name}:{first}:{last}"),
                    candidate_row(index + 1, name, buttons.into()),
                ));
            }
            let addable = self.addable_profiles(&role);
            if !addable.is_empty() {
                let key = format!("{role}:add:{}", addable.join("\u{1f}"));
                let callback_role = role.clone();
                rows.push(KeyedView::new(
                    key.clone(),
                    Grid::new()
                        .min_height(tokens::height::FORM_ROW)
                        .keyed_children(vec![KeyedView::new(
                            key,
                            controls::enum_width(ComboBox::new())
                                .items_source(addable)
                                .selected_index(None)
                                .placeholder_text("Add a profile")
                                .automation_name(format!("Add a profile to {role}"))
                                .vertical_alignment(VerticalAlignment::Center)
                                .on_selection_changed(context.callback(move |index| {
                                    Message::Settings(SettingsMsg::RoutingAdded(
                                        callback_role.clone(),
                                        index,
                                    ))
                                })),
                        )]),
                ));
            }
            groups.push(KeyedView::new(
                format!("role:{role}"),
                StackPanel::new().spacing(tokens::spacing::SM).children((
                    controls::section_heading(headline, supporting, reset),
                    controls::settings_card(rows),
                )),
            ));
        }
        groups.push(KeyedView::new(
            "new-role",
            controls::settings_card(vec![KeyedView::new(
                "new-role",
                controls::form_row(
                    "Another role",
                    controls::field()
                        .text(self.settings.new_role.clone())
                        .placeholder_text("Role name, for example research")
                        .automation_name("New role name")
                        .on_text_changed(crate::views::text_edits(
                            context.callback(|text| {
                                Message::Settings(SettingsMsg::NewRoleChanged(text))
                            }),
                        ))
                        .into(),
                    Some(
                        controls::outlined()
                            .is_enabled(!self.settings.new_role.trim().is_empty())
                            .automation_name("Add role")
                            .on_click(context.message(Message::Settings(SettingsMsg::RoleAdded)))
                            .content(controls::label("Add role"))
                            .into(),
                    ),
                ),
            )]),
        ));
        StackPanel::new()
            .spacing(tokens::spacing::MD)
            .keyed_children(groups)
            .into()
    }
}

/// One routing candidate row: its place in the order, its name and the
/// reorder / remove buttons.
fn candidate_row(place: usize, name: &str, buttons: View) -> View {
    Grid::new()
        .min_height(tokens::height::CONTROL)
        .columns([
            GridLength::Pixel(tokens::layout::TREE_INDENT),
            GridLength::STAR,
            GridLength::Auto,
        ])
        .children((
            controls::secondary(format!("{place}")).vertical_alignment(VerticalAlignment::Center),
            controls::body(name.to_owned())
                .grid_column(1)
                .vertical_alignment(VerticalAlignment::Center)
                .text_trimming(TextTrimming::CharacterEllipsis),
            Border::new().grid_column(2).content(buttons),
        ))
        .into()
}

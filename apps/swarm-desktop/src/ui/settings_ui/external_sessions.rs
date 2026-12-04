use super::*;

const SESSION_SOURCE_CHANGED: &str =
    "The native inventory source changed. Refresh to start from the first page.";

impl DesktopApp {
    fn external_session_profiles(&self) -> Vec<&eliot_core::api::ProfileSummary> {
        let Some(inventory) = self.harness_ui() else {
            return Vec::new();
        };
        self.launch
            .profile_summaries
            .iter()
            .filter(|profile| {
                inventory
                    .ui_for(&profile.harness)
                    .is_some_and(|ui| ui.native_discovery)
            })
            .collect()
    }

    pub(super) fn select_external_session_profile(&mut self, index: Option<usize>) {
        let selected = index.and_then(|index| {
            self.external_session_profiles()
                .get(index)
                .map(|p| p.name.clone())
        });
        if selected != self.settings.external_session_profile {
            self.settings.external_session_profile = selected;
            self.invalidate_external_sessions();
        }
    }

    pub(in crate::ui) fn invalidate_external_sessions(&mut self) {
        self.settings.external_session_sequence =
            self.settings.external_session_sequence.wrapping_add(1);
        self.settings.external_session_page = None;
        self.settings.external_session_error = None;
        self.settings.external_session_loading = false;
    }

    pub(super) fn read_external_sessions(
        &mut self,
        next_page: bool,
        context: &ComponentContext<Self>,
    ) {
        let Some(profile) = self.settings.external_session_profile.clone() else {
            return;
        };
        let Some(summary) = self
            .external_session_profiles()
            .into_iter()
            .find(|summary| summary.name == profile)
        else {
            self.settings.external_session_page = None;
            self.settings.external_session_error =
                Some("This profile no longer supports session discovery.".to_owned());
            return;
        };
        if self.settings.external_session_loading {
            return;
        }

        let cursor = if next_page {
            self.settings
                .external_session_page
                .as_ref()
                .and_then(|page| page.next_cursor.clone())
        } else {
            None
        };
        if next_page && cursor.is_none() {
            return;
        }
        let native_scope = next_page
            .then(|| {
                self.settings
                    .external_session_page
                    .as_ref()
                    .map(|page| page.native_scope.clone())
            })
            .flatten();
        let harness = summary.harness.clone();
        let Ok(data_dir) = self.data_dir.clone() else {
            self.settings.external_session_page = None;
            self.settings.external_session_error =
                Some("Daemon data directory unavailable".to_owned());
            return;
        };

        self.settings.external_session_sequence =
            self.settings.external_session_sequence.wrapping_add(1);
        let sequence = self.settings.external_session_sequence;
        self.settings.external_session_page = None;
        self.settings.external_session_error = None;
        self.settings.external_session_loading = true;
        let request = eliot_core::api::AgentDiscoverRequest {
            profile: profile.clone(),
            harness: Some(harness),
            native_scope,
            cursor,
            archived: false,
            limit: 100,
            adoption_preflight: None,
        };
        let _task = context.spawn_background(move |_| {
            let reply = client::block_on(client::call(&data_dir, &request))
                .map_err(|error| {
                    if error.code == eliot_core::ErrorCode::CursorMismatch {
                        SESSION_SOURCE_CHANGED.to_owned()
                    } else {
                        "The selected harness could not provide session inventory. Refresh to try again."
                            .to_owned()
                    }
                });
            Message::Settings(SettingsMsg::ExternalSessionsLoaded(
                sequence,
                profile,
                reply,
            ))
        });
    }

    pub(super) fn external_sessions_loaded(
        &mut self,
        sequence: u64,
        profile: String,
        result: Fallible<eliot_core::api::DiscoverPage>,
    ) {
        if sequence != self.settings.external_session_sequence
            || self.settings.external_session_profile.as_deref() != Some(profile.as_str())
        {
            return;
        }
        self.settings.external_session_loading = false;
        match result {
            Ok(page) => {
                self.settings.external_session_error = None;
                self.settings.external_session_page = Some(page);
            }
            Err(error) => {
                self.settings.external_session_page = None;
                self.settings.external_session_error = Some(if error == SESSION_SOURCE_CHANGED {
                    SESSION_SOURCE_CHANGED.to_owned()
                } else {
                    "The selected harness could not provide session inventory. Refresh to try again."
                        .to_owned()
                });
            }
        }
    }

    pub(super) fn external_sessions_page(&self, context: &mut ViewContext<Self>) -> View {
        let profiles = self.external_session_profiles();
        let selected_index = self
            .settings
            .external_session_profile
            .as_deref()
            .and_then(|selected| profiles.iter().position(|profile| profile.name == selected));
        let options: Vec<String> = profiles
            .iter()
            .map(|profile| profile.name.clone())
            .collect();
        let picker = Grid::new()
            .columns([GridLength::STAR, GridLength::Auto])
            .column_spacing(tokens::spacing::SM)
            .children((
                ComboBox::new()
                    .items_source(options)
                    .selected_index(selected_index)
                    .placeholder_text("Select a profile")
                    .automation_name("Native session profile")
                    .on_selection_changed(context.callback(|index| {
                        Message::Settings(SettingsMsg::ExternalSessionProfile(index))
                    })),
                controls::text_button()
                    .grid_column(1)
                    .is_enabled(selected_index.is_some() && !self.settings.external_session_loading)
                    .automation_name("Refresh external sessions")
                    .on_click(
                        context.message(Message::Settings(SettingsMsg::ExternalSessionsRefresh)),
                    )
                    .content(controls::label("Refresh")),
            ));
        let mut rows = vec![KeyedView::new(
            "profile",
            controls::setting_row(
                "Native profile",
                "Read session metadata through the selected harness.",
                View::from(picker),
            ),
        )];

        if profiles.is_empty() {
            rows.push(KeyedView::new(
                "no-profiles",
                controls::setting_row(
                    "No supported profiles",
                    "Configure a harness profile with native session discovery.",
                    None,
                ),
            ));
        }

        if self.settings.external_session_loading {
            rows.push(KeyedView::new(
                "reading",
                controls::setting_row("Reading sessions…", "", None),
            ));
        }
        if let Some(error) = &self.settings.external_session_error {
            rows.push(KeyedView::new(
                "error",
                controls::setting_row("Inventory unavailable", error, None),
            ));
        }
        if let Some(page) = &self.settings.external_session_page {
            let now = crate::handoff::now_ms();
            let observed = page
                .observed_at
                .filter(|at| *at >= 0)
                .map(|at| age_words(now, at));
            let observed = observed.as_deref().map_or_else(
                || "Read time unavailable".to_owned(),
                |age| format!("Read {age}"),
            );
            let coverage = if page.coverage.complete {
                "End of inventory"
            } else {
                "More sessions available"
            };
            rows.push(KeyedView::new(
                "read-status",
                controls::section_heading(
                    "Sessions",
                    &format!("{} · {coverage} · Custody unknown", observed),
                    page.next_cursor.as_ref().map(|_| {
                        controls::text_button()
                            .is_enabled(!self.settings.external_session_loading)
                            .automation_name("Read the next session page")
                            .on_click(
                                context
                                    .message(Message::Settings(SettingsMsg::ExternalSessionsMore)),
                            )
                            .content(controls::label("Next page"))
                            .into()
                    }),
                ),
            ));
            if page.subjects.is_empty() {
                rows.push(KeyedView::new(
                    "empty",
                    controls::secondary("No sessions were returned for this page."),
                ));
            }
            for (index, subject) in page.subjects.iter().enumerate() {
                let activity = subject
                    .updated_at
                    .filter(|at| *at >= 0)
                    .map(|at| format!("Last activity {}", age_words(now, at)))
                    .unwrap_or_else(|| "Activity time unavailable".to_owned());
                let source = safe_source(subject.source.as_deref());
                let state = safe_state(&subject.state);
                let custody = match subject.custody.as_ref() {
                    Some(eliot_core::api::DiscoverCustody::Unknown) | None => "Custody unknown",
                };
                let detail = format!("{source} · {state} · {activity} · {custody}");
                rows.push(KeyedView::new(
                    format!("session:{index}"),
                    controls::setting_row(&subject.native_ref, &detail, None),
                ));
            }
        }

        StackPanel::new()
            .spacing(tokens::spacing::SM)
            .children((
                controls::section_heading(
                    "External sessions",
                    "Native identities and activity time from the selected reader.",
                    None,
                ),
                controls::settings_card(rows),
            ))
            .into()
    }
}

fn safe_source(source: Option<&str>) -> &'static str {
    match source {
        Some("cli") => "CLI",
        Some("vscode") => "VS Code",
        Some("exec") => "Exec",
        Some("appServer") => "App server",
        Some("subAgent") => "Sub-agent",
        Some("subAgentReview") => "Sub-agent review",
        Some("subAgentCompact") => "Sub-agent compact",
        Some("subAgentThreadSpawn") => "Sub-agent thread",
        Some("subAgentOther") => "Other sub-agent",
        _ => "Source unknown",
    }
}

fn safe_state(state: &str) -> &'static str {
    match state {
        "idle" => "Idle",
        "busy" => "Active",
        "waiting" => "Waiting",
        _ => "State unknown",
    }
}

fn age_words(now_ms: i64, at_ms: i64) -> String {
    match crate::nav::short_age(now_ms, at_ms).as_str() {
        "now" => "just now".to_owned(),
        age => format!("{age} ago"),
    }
}

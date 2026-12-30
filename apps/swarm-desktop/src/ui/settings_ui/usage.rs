use super::*;

impl DesktopApp {
    pub(super) fn load_today(&self, context: &ComponentContext<Self>) {
        use eliot_core::api::{AutonomyCoverage, AutonomyRequest, AutonomyResponse};
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let _task = context.spawn_background(move |_| {
            let request = AutonomyRequest {
                since_ms: Some(crate::monitor::today_start_ms()),
            };
            let reply = client::block_on(eliot_client::client_call_typed::<_, AutonomyResponse>(
                &data_dir,
                "autonomy.get",
                &request,
            ));
            let line = match reply {
                Ok(report)
                    if let Some(total) =
                        report.usage.counts.as_ref().and_then(|u| u.observed_tokens) =>
                {
                    let total = crate::monitor::group(total as i64);
                    let suffix = if report.usage.coverage == AutonomyCoverage::Complete {
                        ""
                    } else {
                        " (unknown)"
                    };
                    format!("Chats used {total} tokens today.{suffix}")
                }
                Ok(report) if report.usage.coverage == AutonomyCoverage::Complete => {
                    "Chats used 0 tokens today.".to_owned()
                }
                _ => "Tokens today: unknown".to_owned(),
            };
            Message::Settings(SettingsMsg::TodayLoaded(line))
        });
    }

    /// Every limit of every maker in one place, then the makers that report
    /// none in one line.
    pub(super) fn limits_page(&self, context: &mut ViewContext<Self>) -> View {
        let now = crate::handoff::now_ms();
        let refresh = Button::new()
            .is_enabled(!self.settings.quotas_reading() && !self.usage.holds_loading)
            .automation_name("Read the limits again")
            .on_click(context.message(Message::Settings(SettingsMsg::UsageRefresh)))
            .content("Refresh");
        let mut items = vec![KeyedView::new(
            "read",
            page_ui::toolbar(
                controls::secondary(self.usage_updated(now)),
                vec![KeyedView::new("refresh", refresh)],
            ),
        )];
        let installed = |harness: &str| {
            let catalog = self.launch.catalog.as_ref()?.as_ref().ok()?;
            let entry = catalog
                .harnesses
                .iter()
                .find(|entry| entry.harness == harness)?;
            Some(entry.installed)
        };
        let (mut silent, mut unread) = (Vec::new(), Vec::new());
        for harness in crate::picker::HARNESSES {
            let name = crate::picker::harness_label(harness);
            let read = self.settings.quotas.get(harness);
            let reply = read.and_then(|read| read.as_ref().ok());
            let windows = reply.map(crate::quota::windows).unwrap_or_default();
            let held = self.account_hold(harness);
            if windows.is_empty() && held.is_none() {
                match read {
                    _ if installed(harness) == Some(false) => {}
                    Some(Ok(reply)) if !crate::quota::failed(reply) => silent.push(name),
                    Some(_) => unread.push(name),
                    None => {}
                }
                continue;
            }
            let plan = reply.and_then(crate::quota::plan).unwrap_or_default();
            let mut rows = vec![KeyedView::new(
                "name",
                now_ui::ends_line(page_ui::heading(name), controls::secondary(plan)),
            )];
            if let Some(hold) = held {
                rows.push(KeyedView::new(
                    "hold",
                    InfoBar::new()
                        .is_open(true)
                        .is_closable(false)
                        .severity(InfoBarSeverity::Warning)
                        .title("Its agents cannot work now")
                        .message(hold_words(hold, now)),
                ));
            }
            for (index, window) in windows.iter().enumerate() {
                rows.push(KeyedView::new(index, limit(name, window, now)));
            }
            items.push(KeyedView::new(
                harness,
                page_ui::panel(tokens::spacing::INSET, rows),
            ));
        }
        if items.len() == 1 && self.settings.quotas_reading() {
            items.push(KeyedView::new(
                "reading",
                ProgressBar::new().is_indeterminate(true),
            ));
        }
        for (key, names, words) in [
            ("silent", silent, "do not report limits."),
            ("unread", unread, "could not be read now."),
        ] {
            if !names.is_empty() {
                let line = format!("{} {words}", names.join(" and "));
                items.push(KeyedView::new(key, page_ui::quiet(line)));
            }
        }
        if let Some(line) = &self.settings.today {
            items.push(KeyedView::new("tokens", page_ui::quiet(line.clone())));
        }
        StackPanel::new()
            .spacing(tokens::spacing::MD)
            .keyed_children(items)
            .into()
    }

    /// Advanced's storage row: the store's size and what retention prunes,
    /// from `daemon.status` (read when Advanced opens).
    pub(super) fn storage_row(&self) -> View {
        let (value, note) = match self.settings.fleet.as_ref() {
            None => ("…".to_owned(), "Reading…".to_owned()),
            Some(Err(error)) => (
                "—".to_owned(),
                format!("Not read: {}", crate::state::plain_error(error)),
            ),
            Some(Ok(fleet)) => retention_lines(fleet.retention.as_ref()),
        };
        controls::setting_row(
            "Storage and history",
            &note,
            View::from(controls::body(value)),
        )
    }
}

/// One limit: its name, what is left, until when, and the bar.
fn limit(maker: &str, window: &crate::quota::Window, now: i64) -> View {
    let name = window.name();
    let left = window.left(now);
    let remaining = window.remaining as f64;
    StackPanel::new()
        .spacing(tokens::spacing::XS)
        .children((
            now_ui::ends_line(controls::body(name.clone()), controls::body(left.clone())),
            ProgressBar::new()
                .maximum(100.0)
                .value(remaining)
                .show_error(remaining < controls::QUOTA_LOW)
                .automation_name(format!("{maker}, {name}: {left}")),
        ))
        .into()
}

/// Why a whole account cannot work and when Swarm tries again.
fn hold_words(hold: &eliot_core::ProviderHold, now: i64) -> String {
    use eliot_core::ProviderRestrictionKind as Kind;
    let why = match hold.kind {
        Kind::RateLimit | Kind::Quota => "The limit is used up.",
        Kind::Auth => "You are signed out.",
        _ => "The maker does not answer.",
    };
    match hold.retry_after.or(hold.next_probe_at) {
        Some(at) => format!("{why} Swarm tries again {}.", usage_ui::clock(at, now)),
        None => why.to_owned(),
    }
}

/// The storage row: the store's size as the value; what retention keeps,
/// or why that could not be read, as the note. An unreadable
/// configuration is never shown as "kept forever".
pub(super) fn retention_lines(view: Option<&eliot_core::api::RetentionView>) -> (String, String) {
    let Some(view) = view else {
        return (
            "—".to_owned(),
            "This Swarm reports no storage view.".to_owned(),
        );
    };
    let size = crate::monitor::bytes_label(Some(view.db_bytes.saturating_add(view.wal_bytes)));
    if let Some(error) = &view.config_error {
        return (
            size,
            format!(
                "What history is kept could not be read: config.toml failed to load ({error})."
            ),
        );
    }
    if view.unbounded {
        // The daemon's size advisory says the unbounded store has grown
        // large; the size itself is shown beside this line.
        let advisory = if view.size_advisory.is_some() {
            " Set retention windows to keep the store smaller (configuration.md)."
        } else {
            ""
        };
        return (
            size,
            format!("Retention off. All history is kept.{advisory}"),
        );
    }
    let window = |days: Option<i64>| {
        days.map_or_else(
            || "kept".to_owned(),
            |days| format!("{days} {}", if days == 1 { "day" } else { "days" }),
        )
    };
    (
        size,
        format!(
            "History kept: events {}, child processes {}, commands {}, mail {}.",
            view.events_days.map_or_else(
                || view
                    .events_seconds
                    .map_or_else(|| "kept".to_owned(), |seconds| format!("{seconds}s")),
                |days| window(Some(days)),
            ),
            view.processes_seconds
                .map_or_else(|| "kept".to_owned(), |seconds| format!("{seconds}s")),
            window(view.commands_days),
            window(view.mail_days)
        ),
    )
}

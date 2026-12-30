//! The makers' limits and the holds of their accounts. Reading a limit
//! starts the maker's own app, so the limits are read when their page opens
//! and twice an hour for the navigation's bars.

use super::*;
use eliot_core::api::ProviderHoldsResponse;

/// The provider holds and when the limits were last read in full.
#[derive(Default)]
pub(super) struct UsageState {
    pub(super) holds: Option<Fallible<ProviderHoldsResponse>>,
    pub(super) holds_loading: bool,
    /// When the last quota read of every harness settled (ms since the
    /// epoch).
    pub(super) read_at: Option<i64>,
}

/// Reading the limits starts each maker's own app, so the pane's bars are
/// read twice an hour.
const STALE_MS: i64 = 30 * 60 * 1000;

impl UsageState {
    pub(super) fn stale(&self) -> bool {
        self.read_at
            .is_none_or(|at| crate::handoff::now_ms() - at >= STALE_MS)
    }
}

impl DesktopApp {
    /// Read the limits of every harness and the provider holds once (their
    /// page opened, or Refresh).
    pub(super) fn read_usage(&mut self, context: &ComponentContext<Self>) {
        self.load_quotas(context);
        self.load_holds(context);
    }

    fn load_holds(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        if self.usage.holds_loading {
            return;
        }
        self.usage.holds_loading = true;
        let _task = context.spawn_background(move |_| {
            let reply = client::block_on(config_client::provider_holds(&data_dir))
                .map_err(|error| error.user_message());
            Message::Shell(ShellMsg::HoldsLoaded(Box::new(reply)))
        });
    }

    pub(super) fn holds_loaded(&mut self, reply: Fallible<ProviderHoldsResponse>) {
        self.usage.holds_loading = false;
        self.usage.holds = Some(reply);
    }

    /// The hold that stops a maker's whole account. A held route or model
    /// leaves the others working and is not one.
    pub(super) fn account_hold(&self, harness: &str) -> Option<&eliot_core::ProviderHold> {
        let holds = &self.usage.holds.as_ref()?.as_ref().ok()?.holds;
        holds.iter().find(|hold| {
            (hold.scope.starts_with("account:") || hold.scope.starts_with("account-id:"))
                && hold
                    .source
                    .as_ref()
                    .is_some_and(|source| source.harness == harness)
        })
    }

    /// "Updated 14:05" once every harness was read, "Reading…" meanwhile.
    pub(super) fn usage_updated(&self, now: i64) -> String {
        match self.usage.read_at {
            _ if self.settings.quotas_reading() => "Reading…".to_owned(),
            Some(at) => format!("Updated {}", clock(at, now)),
            None => String::new(),
        }
    }

    /// The composer's usage flyout: its content, then
    /// the way to all limits.
    pub(super) fn usage_menu(
        &self,
        width: f64,
        content: View,
        context: &mut ViewContext<Self>,
    ) -> View {
        StackPanel::new()
            .width(width)
            .spacing(tokens::spacing::XS)
            .automation_name("Usage")
            .children((
                Border::new()
                    .margin(Thickness::new(
                        tokens::spacing::SM,
                        tokens::spacing::SM,
                        tokens::spacing::SM,
                        0.0,
                    ))
                    .content(content),
                controls::divider(),
                controls::row(false)
                    .automation_name("All limits")
                    .on_click(context.message(Message::Shell(ShellMsg::SettingsPage(
                        settings_ui::Page::Usage,
                    ))))
                    .content(controls::row_content(
                        None,
                        "All limits",
                        "",
                        controls::icon(controls::glyph::CHEVRON_RIGHT),
                    )),
            ))
            .into()
    }
}

/// A time on the local clock: "14:20" today, "Fri 09:00" within the
/// week, "24 Nov 09:00" beyond.
pub(in crate::ui) fn clock(at_ms: i64, now_ms: i64) -> String {
    let (Some(at), Some(now)) = (
        crate::monitor::local_zoned(at_ms),
        crate::monitor::local_zoned(now_ms),
    ) else {
        return String::new();
    };
    let days = at.date().duration_since(now.date()).as_secs() / 86_400;
    let format = if days == 0 {
        "%H:%M"
    } else if (-6..=6).contains(&days) {
        "%a %H:%M"
    } else {
        "%-d %b %H:%M"
    };
    at.strftime(format).to_string()
}

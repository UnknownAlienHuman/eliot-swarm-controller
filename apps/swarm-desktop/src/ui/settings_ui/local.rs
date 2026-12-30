//! The models that run on this computer (`local.run`): their state, and
//! Load, Unload and Stop on the Models page.

use super::*;
use eliot_core::api::{LocalAction, LocalRequest, LocalResponse};

/// One model of the local server as its program reports it.
#[derive(Clone, Debug)]
pub(in crate::ui) struct LocalModel {
    id: String,
    state: String,
}

impl DesktopApp {
    /// Read the local models, or carry out one action and read them again.
    pub(super) fn local_run(
        &mut self,
        action: LocalAction,
        model: Option<String>,
        context: &ComponentContext<Self>,
    ) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        if self.settings.local_busy.is_some() {
            return;
        }
        self.settings.local_busy = Some((action, model.clone()));
        let _task = context.spawn_background(move |_| {
            let call = |action, model| {
                client::block_on(eliot_client::client_call_typed::<_, LocalResponse>(
                    &data_dir,
                    "local.run",
                    &LocalRequest { action, model },
                ))
            };
            let done = match action {
                LocalAction::Models => Ok(()),
                _ => call(action, model).map(drop),
            }
            .map_err(|error| *error.message);
            let models = match call(LocalAction::Models, None) {
                Ok(reply) => Ok(reply.result["models"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|model| LocalModel {
                        id: model["id"].as_str().unwrap_or_default().to_owned(),
                        state: model["state"].as_str().unwrap_or_default().to_owned(),
                    })
                    .collect()),
                // No local server is set up: the page says nothing about it.
                Err(error) if error.code == ErrorCode::NotFound => Ok(Vec::new()),
                Err(error) => Err(*error.message),
            };
            Message::Settings(SettingsMsg::LocalRead(done.err(), Box::new(models)))
        });
    }

    /// "On this computer": absent without a local server.
    pub(super) fn local_models(&self, context: &mut ViewContext<Self>) -> Option<View> {
        let busy = self.settings.local_busy.as_ref();
        let models = match self.settings.local.as_ref()? {
            Ok(models) if models.is_empty() => return None,
            Ok(models) => models.as_slice(),
            Err(_) => &[],
        };
        let running = models.iter().any(|model| model.state != "down");
        let stop = controls::text_button()
            .is_enabled(running && busy.is_none())
            .automation_name("Stop the local model server")
            .on_click(
                context.message(Message::Settings(SettingsMsg::LocalRequested(
                    LocalAction::Stop,
                    None,
                ))),
            )
            .content("Stop server");
        let mut items = vec![KeyedView::new(
            "title",
            page_ui::toolbar(
                page_ui::heading("On this computer"),
                vec![KeyedView::new("stop", stop)],
            ),
        )];
        let failed = self
            .settings
            .local
            .as_ref()
            .and_then(|read| read.as_ref().err());
        for (key, error) in [
            ("read", failed),
            ("action", self.settings.local_error.as_ref()),
        ] {
            if let Some(error) = error {
                items.push(KeyedView::new(key, page_ui::error_line(error.clone())));
            }
        }
        let rows =
            models
                .iter()
                .map(|model| {
                    let mine = busy.filter(|(action, id)| {
                        *action == LocalAction::Stop || id.as_ref() == Some(&model.id)
                    });
                    let loaded = model.state == "loaded";
                    let words = match mine {
                        Some((LocalAction::Load, _)) => "Loading…",
                        Some((LocalAction::Unload, _)) => "Unloading…",
                        Some((LocalAction::Stop, _)) => "Stopping…",
                        _ if loaded => "Loaded",
                        _ if model.state == "loading" => "Loading…",
                        _ => "Not loaded. It is loaded when a chat starts with it.",
                    };
                    let (label, action) = if loaded {
                        ("Unload", LocalAction::Unload)
                    } else {
                        ("Load", LocalAction::Load)
                    };
                    let button =
                        Button::new()
                            .is_enabled(busy.is_none() && model.state != "loading")
                            .automation_name(format!("{label} {}", model.id))
                            .on_click(context.message(Message::Settings(
                                SettingsMsg::LocalRequested(action, Some(model.id.clone())),
                            )))
                            .content(label);
                    KeyedView::new(
                        model.id.clone(),
                        controls::setting_row(&model.id, words, View::from(button)),
                    )
                })
                .collect::<Vec<_>>();
        if !rows.is_empty() {
            items.push(KeyedView::new("rows", controls::settings_card(rows)));
        }
        Some(
            StackPanel::new()
                .spacing(tokens::spacing::SM)
                .keyed_children(items)
                .into(),
        )
    }
}

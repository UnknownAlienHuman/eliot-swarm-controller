//! Accepted cron and event triggers shown in the Automations place.

use super::*;
use eliot_core::api::{
    TriggerCheckpointView, TriggerDefinition, TriggersDefinition, TriggersGetResponse,
};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub(super) enum TriggersMsg {
    Loaded(u64, Fallible<TriggersGetResponse>),
    DraftChanged(String),
    Save,
    Saved(u64, Fallible<TriggersGetResponse>),
    RunFolder(String),
    FolderRunFinished(String, String, Fallible<String>),
    Refresh,
}

#[derive(Default)]
pub(super) struct TriggersState {
    pub(super) revision: Option<i64>,
    pub(super) definition: Option<TriggersDefinition>,
    pub(super) draft: String,
    pub(super) checkpoints: Vec<TriggerCheckpointView>,
    pub(super) status: Option<String>,
    pub(super) folder_run_status: std::collections::HashMap<String, String>,
    pub(super) busy: bool,
    folder_run_busy: Option<String>,
    sequence: u64,
}

impl TriggersState {
    pub(super) fn loaded(&self) -> bool {
        self.revision.is_some()
    }
}

impl DesktopApp {
    pub(super) fn load_triggers(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        self.triggers.sequence += 1;
        let sequence = self.triggers.sequence;
        let _task = context.spawn_background(move |_| {
            let result = client::block_on(eliot_client::get_triggers(&data_dir))
                .map_err(|error| error.user_message());
            Message::Triggers(TriggersMsg::Loaded(sequence, result))
        });
    }

    pub(super) fn triggers_update(
        &mut self,
        message: TriggersMsg,
        context: &ComponentContext<Self>,
    ) {
        match message {
            TriggersMsg::Loaded(sequence, result) if sequence == self.triggers.sequence => {
                match result {
                    Ok(read) => self.apply_triggers_read(read),
                    Err(error) => self.triggers.status = Some(error),
                }
            }
            TriggersMsg::Loaded(_, _) => {}
            TriggersMsg::DraftChanged(text) => {
                if !self.triggers.busy {
                    self.triggers.draft = text;
                    self.triggers.status = None;
                }
            }
            TriggersMsg::Save => self.save_triggers(context),
            TriggersMsg::Saved(sequence, result) if sequence == self.triggers.sequence => {
                self.triggers.busy = false;
                match result {
                    Ok(read) => {
                        self.apply_triggers_read(read);
                        self.triggers.status =
                            Some("Accepted trigger definition saved.".to_owned());
                    }
                    Err(error) => {
                        self.triggers.status = Some(format!("Save failed: {error}"));
                    }
                }
            }
            TriggersMsg::Saved(_, _) => {}
            TriggersMsg::RunFolder(trigger_id) => self.run_folder_trigger(trigger_id, context),
            TriggersMsg::FolderRunFinished(trigger_id, mutation_id, result) => {
                if self.triggers.folder_run_busy.as_deref() == Some(trigger_id.as_str()) {
                    self.triggers.folder_run_busy = None;
                }
                self.triggers.folder_run_status.insert(
                    trigger_id,
                    match result {
                        Ok(task_id) => format!("Admitted Task {task_id} with receipt {mutation_id}."),
                        Err(error) => format!(
                            "Folder intake did not settle: {error}. Retry keeps receipt {mutation_id}."
                        ),
                    },
                );
            }
            TriggersMsg::Refresh => self.load_triggers(context),
        }
    }

    fn run_folder_trigger(&mut self, trigger_id: String, context: &ComponentContext<Self>) {
        if self.triggers.folder_run_busy.is_some() {
            return;
        }
        let Some(revision) = self.triggers.revision else {
            self.triggers.folder_run_status.insert(
                trigger_id,
                "Read the accepted definition before running intake.".to_owned(),
            );
            return;
        };
        let Some(trigger) = self.triggers.definition.as_ref().and_then(|definition| {
            definition
                .triggers
                .iter()
                .find(|item| item.id == trigger_id)
        }) else {
            return;
        };
        if !trigger.enabled || trigger.folder.is_none() {
            return;
        }
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let pending = match PendingFolderIntake::open(&data_dir, &trigger_id, revision) {
            Ok(pending) => pending,
            Err(error) => {
                self.triggers.folder_run_status.insert(trigger_id, error);
                return;
            }
        };
        self.triggers.folder_run_busy = Some(trigger_id.clone());
        let mutation_id = pending.id.clone();
        let _task = context.spawn_background(move |_| {
            let mut pending = pending;
            let result = client::block_on(eliot_client::folder_intake(
                &data_dir,
                mutation_id.clone(),
                trigger_id.clone(),
                revision,
                None,
            ))
            .map_err(|error| error.user_message())
            .and_then(|receipt| pending.clear().map(|()| receipt.task_id));
            Message::Triggers(TriggersMsg::FolderRunFinished(
                trigger_id,
                mutation_id,
                result,
            ))
        });
    }

    fn apply_triggers_read(&mut self, read: TriggersGetResponse) {
        let draft = read
            .definition
            .as_ref()
            .and_then(|definition| serde_json::to_string_pretty(definition).ok())
            .unwrap_or_else(|| "{\n  \"trigger\": []\n}".to_owned());
        self.triggers.revision = Some(read.triggers_rev);
        self.triggers.definition = read.definition.clone();
        self.triggers.draft = draft;
        self.triggers.checkpoints = read.checkpoints;
    }

    fn save_triggers(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let Some(expected_rev) = self.triggers.revision else {
            self.triggers.status = Some("Read the accepted definition before saving.".to_owned());
            return;
        };
        let definition = match serde_json::from_str::<TriggersDefinition>(&self.triggers.draft) {
            Ok(definition) => definition,
            Err(error) => {
                self.triggers.status = Some(format!("Definition is not valid JSON: {error}"));
                return;
            }
        };
        self.triggers.busy = true;
        self.triggers.sequence += 1;
        let sequence = self.triggers.sequence;
        let mutation_id = client::new_mutation_id();
        let _task = context.spawn_background(move |_| {
            let result = client::block_on(async {
                eliot_client::edit_triggers(&data_dir, mutation_id, expected_rev, definition)
                    .await?;
                eliot_client::get_triggers(&data_dir).await
            })
            .map_err(|error| error.user_message());
            Message::Triggers(TriggersMsg::Saved(sequence, result))
        });
    }

    pub(super) fn triggers_page(&self, context: &mut ViewContext<Self>) -> View {
        let mut items = vec![KeyedView::new(
            "title",
            page_ui::toolbar(
                page_ui::title("Scheduled and event triggers"),
                vec![KeyedView::new(
                    "refresh",
                    controls::outlined()
                        .content(controls::text("Refresh", tokens::text::BUTTON))
                        .on_click(context.message(Message::Triggers(TriggersMsg::Refresh))),
                )],
            ),
        )];
        items.push(KeyedView::new(
            "summary",
            page_ui::panel(
                tokens::spacing::SM,
                vec![KeyedView::new(
                    "help",
                    controls::text(
                        "Triggers create Tasks or send messages through ordinary admission. Edit the complete accepted definition as JSON. Saves use the revision shown below.",
                        tokens::text::BODY,
                    ),
                )],
            ),
        ));
        let editor = TextBox::new()
            .text(self.triggers.draft.clone())
            .placeholder_text("{ \"trigger\": [] }")
            .automation_name("Accepted trigger definition JSON")
            .accepts_return(true)
            .text_wrapping(TextWrapping::Wrap)
            .min_height(360.0)
            .on_text_changed(crate::views::text_edits(
                context.callback(|text| Message::Triggers(TriggersMsg::DraftChanged(text))),
            ));
        let rev = self
            .triggers
            .revision
            .map_or_else(|| "Not loaded".to_owned(), |rev| rev.to_string());
        items.push(KeyedView::new(
            "definition",
            page_ui::panel(
                tokens::spacing::SM,
                vec![
                    KeyedView::new("heading", page_ui::panel_head("Accepted definition", None)),
                    KeyedView::new(
                        "revision",
                        controls::text(format!("Revision {rev}"), tokens::text::BODY),
                    ),
                    KeyedView::new("editor", editor),
                    KeyedView::new(
                        "save",
                        controls::filled()
                            .content(controls::text(
                                if self.triggers.busy {
                                    "Saving…"
                                } else {
                                    "Save accepted definition"
                                },
                                tokens::text::BUTTON,
                            ))
                            .is_enabled(!self.triggers.busy && self.triggers.loaded())
                            .on_click(context.message(Message::Triggers(TriggersMsg::Save))),
                    ),
                ],
            ),
        ));
        let checkpoints: Vec<KeyedView> = self
            .triggers
            .checkpoints
            .iter()
            .map(|checkpoint| {
                let state = if let Some(reason) = &checkpoint.disabled_reason {
                    format!("Disabled: {reason}")
                } else if let Some(pending) = &checkpoint.pending {
                    format!("Pending firing {} at cursor {}", pending.id, pending.cursor)
                } else {
                    format!(
                        "Cursor {} · revision {}",
                        checkpoint.cursor, checkpoint.revision
                    )
                };
                KeyedView::new(
                    checkpoint.trigger_id.clone(),
                    page_ui::kv(
                        &checkpoint.trigger_id,
                        controls::text(state, tokens::text::BODY),
                    ),
                )
            })
            .collect();
        items.push(KeyedView::new(
            "checkpoints",
            page_ui::panel(
                tokens::spacing::SM,
                vec![
                    KeyedView::new("heading", page_ui::panel_head("Scheduler status", None)),
                    KeyedView::new(
                        "rows",
                        StackPanel::new()
                            .spacing(tokens::spacing::SM)
                            .keyed_children(checkpoints),
                    ),
                ],
            ),
        ));
        if let Some(definition) = &self.triggers.definition {
            let cards: Vec<KeyedView> = definition
                .triggers
                .iter()
                .map(|trigger| self.trigger_card(trigger, context))
                .collect();
            items.push(KeyedView::new(
                "triggers",
                page_ui::panel(tokens::spacing::SM, cards),
            ));
        }
        if let Some(status) = &self.triggers.status {
            items.push(KeyedView::new(
                "status",
                page_ui::panel(
                    tokens::spacing::SM,
                    vec![KeyedView::new(
                        "text",
                        controls::text(status, tokens::text::BODY),
                    )],
                ),
            ));
        }
        page_ui::page("Accepted triggers", tokens::layout::READING_WIDTH, items)
    }

    fn trigger_card(
        &self,
        trigger: &TriggerDefinition,
        context: &mut ViewContext<Self>,
    ) -> KeyedView {
        let mut details = vec![format!(
            "Revision {}",
            self.triggers.revision.unwrap_or_default()
        )];
        if let Some(cron) = &trigger.cron {
            details.push(format!("Cron {} ({})", cron.expression, cron.timezone));
        }
        if let Some(event) = &trigger.on_event {
            details.push(format!("Event {}", event.kind));
        }
        if let Some(folder) = &trigger.folder {
            details.push(format!(
                "Folder {} · max {} busy",
                folder.path, folder.max_busy
            ));
        }
        let checkpoint = self
            .triggers
            .checkpoints
            .iter()
            .find(|checkpoint| checkpoint.trigger_id == trigger.id);
        if let Some(reason) =
            checkpoint.and_then(|checkpoint| checkpoint.disabled_reason.as_deref())
        {
            details.push(format!("Disabled: {reason}"));
        } else if let Some(pending) = checkpoint.and_then(|checkpoint| checkpoint.pending.as_ref())
        {
            details.push(format!("Pending firing {}", pending.id));
        }
        if !trigger.enabled {
            details.push("Disabled by owner".to_owned());
        }
        let run = trigger.folder.as_ref().map(|_| {
            let button = controls::outlined()
                .automation_name(format!("Run folder intake for {}", trigger.id))
                .is_enabled(
                    trigger.enabled
                        && !self.triggers.busy
                        && self.triggers.folder_run_busy.is_none(),
                )
                .on_click(context.message(Message::Triggers(TriggersMsg::RunFolder(
                    trigger.id.clone(),
                ))))
                .content(controls::label("Run now"));
            button.into()
        });
        let mut children = vec![KeyedView::new(
            "head",
            page_ui::panel_head(&trigger.id, run),
        )];
        for (index, detail) in details.into_iter().enumerate() {
            children.push(KeyedView::new(
                format!("detail-{index}"),
                controls::text(detail, tokens::text::BODY),
            ));
        }
        if let Some(status) = self.triggers.folder_run_status.get(&trigger.id) {
            children.push(KeyedView::new(
                "folder-run-status",
                controls::text(status.clone(), tokens::text::BODY),
            ));
        }
        KeyedView::new(
            trigger.id.clone(),
            page_ui::panel(tokens::spacing::SM, children),
        )
    }
}

struct PendingFolderIntake {
    file: File,
    id: String,
}

impl PendingFolderIntake {
    fn open(data_dir: &Path, trigger_id: &str, revision: i64) -> Fallible<Self> {
        use sha2::{Digest, Sha256};

        let mut digest = Sha256::new();
        digest.update(trigger_id.as_bytes());
        digest.update(revision.to_le_bytes());
        let name: String = digest
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let path = data_dir.join(format!("desktop-trigger-intake-{name}"));
        Self::from_path(path)
    }

    fn from_path(path: PathBuf) -> Fallible<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(|error| format!("Could not open the saved folder intake receipt: {error}"))?;
        file.try_lock()
            .map_err(|error| format!("Could not lock the saved folder intake receipt: {error}"))?;
        let mut id = String::new();
        (&mut file)
            .take(28)
            .read_to_string(&mut id)
            .map_err(|error| format!("Could not read the saved folder intake receipt: {error}"))?;
        if id.is_empty() {
            id = client::new_mutation_id();
            file.write_all(id.as_bytes())
                .and_then(|()| file.sync_all())
                .map_err(|error| format!("Could not save the folder intake receipt: {error}"))?;
        } else {
            id.parse::<ulid::Ulid>()
                .map_err(|_| "The saved folder intake receipt is invalid.".to_owned())?;
        }
        Ok(Self { file, id })
    }

    fn clear(&mut self) -> Fallible<()> {
        self.file
            .set_len(0)
            .and_then(|()| self.file.sync_all())
            .and_then(|()| self.file.rewind())
            .map_err(|error| format!("Could not clear the settled folder intake receipt: {error}"))
    }
}

//! Accepted cron and event triggers shown in the Automations place.

use super::*;
use eliot_core::api::{
    TriggerCheckpointView, TriggerDefinition, TriggersDefinition, TriggersEditResponse,
    TriggersGetResponse, inference::sha256_hex,
};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub(super) enum TriggersMsg {
    Loaded(u64, PathBuf, Fallible<TriggersGetResponse>),
    DraftChanged(String),
    Save,
    Saved(String, eliot_core::Result<TriggersEditResponse>),
    ReloadAccepted,
    RunFolder(PathBuf, String, i64),
    FolderRunFinished(PathBuf, String, i64, String),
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
    saving: Option<String>,
    /// Revision the unsaved draft edits, independent of later reads.
    draft_revision: Option<i64>,
    read_error: Option<String>,
    folder_run_busy: Option<(PathBuf, String, i64)>,
    /// Root and revision of the accepted definition read for Run now.
    folder_read: Option<(PathBuf, i64)>,
    sequence: u64,
}

impl TriggersState {
    pub(super) fn loaded(&self) -> bool {
        self.revision.is_some()
    }

    fn edit_revision(&self) -> Option<i64> {
        self.draft_revision.or(self.revision)
    }

    fn busy(&self) -> bool {
        self.saving.is_some()
    }

    fn reset_draft(&mut self) {
        self.draft = self
            .definition
            .as_ref()
            .and_then(|definition| serde_json::to_string_pretty(definition).ok())
            .unwrap_or_else(|| "{\n  \"trigger\": []\n}".to_owned());
        self.draft_revision = None;
    }

    fn can_reload_accepted(&self, ledger: &MutationLedger) -> bool {
        !self.busy()
            && self.draft_revision.is_some_and(|base| {
                self.revision.is_some_and(|current| current > base)
                    && !serde_json::from_str::<TriggersDefinition>(&self.draft)
                        .ok()
                        .and_then(|definition| edit_key(base, &definition).ok())
                        .is_some_and(|key| ledger.contains(&key))
            })
    }

    fn apply_read(&mut self, read: TriggersGetResponse) {
        self.revision = Some(read.triggers_rev);
        self.definition = read.definition;
        self.checkpoints = read.checkpoints;
        self.read_error = None;
        if self.draft_revision.is_none() {
            self.reset_draft();
        }
    }

    fn apply_receipt(&mut self, receipt: TriggersEditResponse) {
        // Replaying a durable edit may return an older receipt than a read
        // already displayed. Keep the newer accepted projection.
        if self
            .revision
            .is_none_or(|current| current <= receipt.triggers_rev)
        {
            self.revision = Some(receipt.triggers_rev);
            self.definition = Some(receipt.definition);
        }
        self.reset_draft();
    }
}

fn edit_key(revision: i64, definition: &TriggersDefinition) -> serde_json::Result<String> {
    serde_json::to_vec(definition)
        .map(|wire| format!("triggers.edit:{revision}:{}", sha256_hex(&wire)))
}

impl DesktopApp {
    pub(super) fn load_triggers(&mut self, context: &ComponentContext<Self>) {
        if self.triggers.busy() {
            return;
        }
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        self.triggers.sequence += 1;
        let sequence = self.triggers.sequence;
        let _task = context.spawn_background(move |_| {
            let result = client::block_on(eliot_client::get_triggers(&data_dir))
                .map_err(|error| error.user_message());
            Message::Triggers(TriggersMsg::Loaded(sequence, data_dir, result))
        });
    }

    pub(super) fn triggers_update(
        &mut self,
        message: TriggersMsg,
        context: &ComponentContext<Self>,
    ) {
        match message {
            TriggersMsg::Loaded(sequence, data_dir, result)
                if sequence == self.triggers.sequence
                    && self.data_dir.as_ref().ok() == Some(&data_dir) =>
            {
                match result {
                    Ok(read) => {
                        self.triggers.folder_read = Some((data_dir, read.triggers_rev));
                        self.triggers.apply_read(read);
                    }
                    Err(error) => self.triggers.read_error = Some(error),
                }
            }
            TriggersMsg::Loaded(..) => {}
            TriggersMsg::DraftChanged(text) => {
                if !self.triggers.busy() && self.triggers.draft != text {
                    self.triggers.draft_revision = self.triggers.edit_revision();
                    self.triggers.draft = text;
                    self.triggers.status = None;
                }
            }
            TriggersMsg::Save => self.save_triggers(context),
            TriggersMsg::Saved(key, result) => {
                if self.triggers.saving.as_deref() != Some(&key) {
                    return;
                }
                self.triggers.saving = None;
                self.ledger.settle(&key, &result);
                match result {
                    Ok(receipt) => {
                        self.triggers.folder_read = None;
                        self.triggers.apply_receipt(receipt);
                        self.triggers.status =
                            Some("Accepted trigger definition saved.".to_owned());
                        self.load_triggers(context);
                    }
                    Err(error) if crate::state::uncertain(&error) => {
                        self.triggers.status = Some(format!(
                            "Save not confirmed: {}. Saving this definition again keeps the same receipt ID.",
                            error.user_message()
                        ));
                    }
                    Err(error) => {
                        self.triggers.status =
                            Some(format!("Save refused: {}", error.user_message()));
                    }
                }
            }
            TriggersMsg::ReloadAccepted => {
                if self.triggers.can_reload_accepted(&self.ledger) {
                    self.triggers.reset_draft();
                    self.triggers.status = None;
                }
            }
            TriggersMsg::RunFolder(data_dir, trigger_id, revision) => {
                self.run_folder_trigger(data_dir, trigger_id, revision, context);
            }
            TriggersMsg::FolderRunFinished(data_dir, trigger_id, revision, status) => {
                if !matches!(&self.triggers.folder_run_busy,
                    Some((root, busy, rev)) if root == &data_dir && busy == &trigger_id && *rev == revision)
                {
                    return;
                }
                self.triggers.folder_run_busy = None;
                if self.data_dir.as_ref().ok() != Some(&data_dir) {
                    self.alert(format!(
                        "Folder intake for {trigger_id} in {}: {status}",
                        data_dir.display()
                    ));
                    return;
                }
                let status = if self.triggers.revision == Some(revision) {
                    status
                } else {
                    format!("{status} (trigger revision {revision})")
                };
                self.triggers.folder_run_status.insert(trigger_id, status);
            }
            TriggersMsg::Refresh => self.load_triggers(context),
        }
    }

    fn folder_run_basis(&self) -> Option<(&PathBuf, i64)> {
        let (root, revision) = self.triggers.folder_read.as_ref()?;
        (self.data_dir.as_ref().ok() == Some(root) && self.triggers.revision == Some(*revision))
            .then_some((root, *revision))
    }

    fn run_folder_trigger(
        &mut self,
        data_dir: PathBuf,
        trigger_id: String,
        revision: i64,
        context: &ComponentContext<Self>,
    ) {
        if self.triggers.busy()
            || self.triggers.folder_run_busy.is_some()
            || self.folder_run_basis() != Some((&data_dir, revision))
        {
            return;
        }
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
        self.triggers.folder_run_busy = Some((data_dir.clone(), trigger_id.clone(), revision));
        let _task = context.spawn_background(move |_| {
            let status = match PendingFolderIntake::open(&data_dir, &trigger_id, revision) {
                Ok(mut pending) => {
                    let id = pending.id.clone();
                    match client::block_on(eliot_client::folder_intake(
                        &data_dir,
                        id.clone(),
                        trigger_id.clone(),
                        revision,
                        None,
                    )) {
                        Ok(receipt) => {
                            let admitted =
                                format!("Admitted Task {} with receipt {id}.", receipt.task_id);
                            match pending.clear() {
                                Ok(()) => admitted,
                                Err(warning) => {
                                    format!("{admitted} Local cleanup warning: {warning}.")
                                }
                            }
                        }
                        Err(error) => format!(
                            "Folder intake did not settle: {}. Retry keeps receipt {id}.",
                            error.user_message(),
                        ),
                    }
                }
                Err(error) => error,
            };
            Message::Triggers(TriggersMsg::FolderRunFinished(
                data_dir, trigger_id, revision, status,
            ))
        });
    }

    fn save_triggers(&mut self, context: &ComponentContext<Self>) {
        if self.triggers.busy() {
            return;
        }
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let Some(expected_rev) = self.triggers.edit_revision() else {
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
        let key = match edit_key(expected_rev, &definition) {
            Ok(key) => key,
            Err(error) => {
                self.triggers.status = Some(format!("Definition could not be encoded: {error}"));
                return;
            }
        };
        let id = self.ledger.id_for(&key);
        self.triggers.saving = Some(key.clone());
        self.triggers.draft_revision = Some(expected_rev);
        // Invalidate only reads already in flight. Save settlement is bound
        // to its own exact key, never to a GET sequence.
        self.triggers.sequence += 1;
        let _task = context.spawn_background(move |_| {
            let result = client::block_on(eliot_client::edit_triggers(
                &data_dir,
                id,
                expected_rev,
                definition,
            ));
            Message::Triggers(TriggersMsg::Saved(key, result))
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
                        .is_enabled(!self.triggers.busy())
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
                    )
                    .text_wrapping(TextWrapping::Wrap),
                )],
            ),
        ));
        let editor = TextBox::new()
            .is_enabled(!self.triggers.busy() && self.triggers.loaded())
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
            .edit_revision()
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
                                if self.triggers.busy() {
                                    "Saving…"
                                } else {
                                    "Save accepted definition"
                                },
                                tokens::text::BUTTON,
                            ))
                            .is_enabled(!self.triggers.busy() && self.triggers.loaded())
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
        let checkpoints = if checkpoints.is_empty() && self.triggers.loaded() {
            vec![KeyedView::new(
                "none",
                page_ui::quiet("No accepted trigger has run or been scheduled yet."),
            )]
        } else {
            checkpoints
        };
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
        if self.triggers.can_reload_accepted(&self.ledger) {
            items.push(KeyedView::new(
                "reload-accepted",
                controls::outlined()
                    .content(controls::text(
                        "Discard draft and load accepted definition",
                        tokens::text::BUTTON,
                    ))
                    .on_click(context.message(Message::Triggers(TriggersMsg::ReloadAccepted))),
            ));
        }
        if let Some(error) = &self.triggers.read_error {
            items.push(KeyedView::new(
                "read-error",
                page_ui::error_line(format!("Accepted triggers could not be refreshed: {error}")),
            ));
        }
        if let Some(status) = &self.triggers.status {
            items.push(KeyedView::new(
                "status",
                page_ui::panel(
                    tokens::spacing::SM,
                    vec![KeyedView::new(
                        "text",
                        controls::text(status, tokens::text::BODY)
                            .text_wrapping(TextWrapping::Wrap)
                            .is_text_selection_enabled(true),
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
            let basis = self.folder_run_basis();
            let clicked = basis.map_or(Message::Menu(MenuMsg::Ignored), |(root, revision)| {
                Message::Triggers(TriggersMsg::RunFolder(
                    root.clone(),
                    trigger.id.clone(),
                    revision,
                ))
            });
            let button = controls::outlined()
                .automation_name(format!("Run folder intake for {}", trigger.id))
                .is_enabled(
                    trigger.enabled
                        && basis.is_some()
                        && !self.triggers.busy()
                        && self.triggers.folder_run_busy.is_none(),
                )
                .on_click(context.message(clicked))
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
                .map_err(|error| format!("Could not save the folder intake receipt: {error}"))?;
        } else {
            id.parse::<ulid::Ulid>()
                .map_err(|_| "The saved folder intake receipt is invalid.".to_owned())?;
        }
        // Reopening bytes after a prior failed sync is not proof they were
        // durable. Recheck before this receipt can authorize dispatch.
        file.sync_all()
            .map_err(|error| format!("Could not sync the folder intake receipt: {error}"))?;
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

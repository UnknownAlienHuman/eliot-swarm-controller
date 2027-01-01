//! Automations: what starts by itself, each in one row, a form for one of
//! them and, folded, the whole definition as text.

use super::automation_form::{self, Field, Form};
use super::*;
use eliot_core::api::{
    TriggerAction, TriggerCheckpointView, TriggerDefinition, TriggersDefinition,
    TriggersEditResponse, TriggersGetResponse, sha256_hex,
};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub(super) enum TriggersMsg {
    Loaded(u64, PathBuf, Fallible<TriggersGetResponse>),
    DraftChanged(String),
    Save,
    /// Open the form: for this automation, or for a new one.
    Open(Option<String>),
    Field(Field),
    SaveForm,
    CloseForm,
    Enabled(String, bool),
    Remove(String),
    SourceToggled(bool),
    Saved(String, eliot_core::Result<TriggersEditResponse>),
    ReloadAccepted,
    RunFolder(PathBuf, String, i64),
    FolderRunFinished(PathBuf, String, i64, String),
}

#[derive(Default)]
pub(super) struct TriggersState {
    pub(super) revision: Option<i64>,
    pub(super) definition: Option<TriggersDefinition>,
    pub(super) draft: String,
    pub(super) checkpoints: Vec<TriggerCheckpointView>,
    pub(super) status: Option<String>,
    pub(super) folder_run_status: std::collections::HashMap<String, String>,
    form: Option<Form>,
    source_open: bool,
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
            TriggersMsg::Open(id) => {
                let known = self
                    .triggers
                    .definition
                    .iter()
                    .flat_map(|all| &all.triggers);
                let trigger = known
                    .into_iter()
                    .find(|trigger| Some(&trigger.id) == id.as_ref());
                self.triggers.form = Some(trigger.map_or_else(Form::new, Form::of));
                self.triggers.status = None;
            }
            TriggersMsg::Field(field) => {
                if let Some(form) = &mut self.triggers.form {
                    form.set(field);
                    self.triggers.status = None;
                }
            }
            TriggersMsg::CloseForm => {
                self.triggers.form = None;
                self.triggers.status = None;
            }
            TriggersMsg::SaveForm => {
                let Some(form) = &self.triggers.form else {
                    return;
                };
                let was = form.base.as_ref().map(|base| base.id.clone());
                match form.definition() {
                    Ok(trigger) => self.change_triggers(context, |all| {
                        match all.iter_mut().find(|old| Some(&old.id) == was.as_ref()) {
                            Some(old) => *old = trigger,
                            None => all.push(trigger),
                        }
                    }),
                    Err(missing) => self.triggers.status = Some(missing),
                }
            }
            TriggersMsg::Enabled(id, on) => self.change_triggers(context, |all| {
                all.iter_mut()
                    .filter(|trigger| trigger.id == id)
                    .for_each(|trigger| trigger.enabled = on);
            }),
            TriggersMsg::Remove(id) => {
                self.change_triggers(context, |all| all.retain(|trigger| trigger.id != id));
            }
            TriggersMsg::SourceToggled(open) => self.triggers.source_open = open,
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
                        self.triggers.form = None;
                        self.triggers.status = None;
                        self.load_triggers(context);
                    }
                    Err(error) if crate::state::uncertain(&error) => {
                        self.triggers.status = Some(format!(
                            "It is not known whether this was saved: {}. Save again; nothing happens twice.",
                            error.user_message()
                        ));
                    }
                    Err(error) => {
                        self.triggers.status = Some(format!("Not saved: {}", error.user_message()));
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
                    match client::block_on(eliot_client::folder_intake(
                        &data_dir,
                        pending.id.clone(),
                        trigger_id.clone(),
                        revision,
                        None,
                    )) {
                        Ok(_) => {
                            let admitted = "The task is created.".to_owned();
                            match pending.clear() {
                                Ok(()) => admitted,
                                Err(warning) => {
                                    format!("{admitted} {warning}")
                                }
                            }
                        }
                        Err(error) => format!(
                            "The folder was not taken: {}. Run it again; nothing happens twice.",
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
            self.triggers.status = Some("The automations are not read yet.".to_owned());
            return;
        };
        let definition = match serde_json::from_str::<TriggersDefinition>(&self.triggers.draft) {
            Ok(definition) => definition,
            Err(error) => {
                self.triggers.status = Some(format!("This is not valid JSON: {error}"));
                return;
            }
        };
        let key = match edit_key(expected_rev, &definition) {
            Ok(key) => key,
            Err(error) => {
                self.triggers.status = Some(format!("This could not be saved: {error}"));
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

    /// Save the automations with one change, by the same path as the text.
    fn change_triggers(
        &mut self,
        context: &ComponentContext<Self>,
        change: impl FnOnce(&mut Vec<TriggerDefinition>),
    ) {
        if self.triggers.busy() {
            return;
        }
        let mut definition = self.triggers.definition.clone().unwrap_or_default();
        change(&mut definition.triggers);
        if let Ok(draft) = serde_json::to_string_pretty(&definition) {
            self.triggers.draft_revision = self.triggers.revision;
            self.triggers.draft = draft;
            self.save_triggers(context);
        }
    }

    pub(super) fn triggers_page(&self, context: &mut ViewContext<Self>) -> View {
        let state = &self.triggers;
        let new = controls::filled()
            .is_enabled(!state.busy() && state.loaded() && state.form.is_none())
            .on_click(context.message(Message::Triggers(TriggersMsg::Open(None))))
            .content(controls::text("New automation", tokens::text::BUTTON));
        let mut items = vec![KeyedView::new(
            "title",
            page_ui::toolbar(
                page_ui::title("Automations"),
                vec![KeyedView::new("new", new)],
            ),
        )];
        if let Some(error) = &state.read_error {
            items.push(KeyedView::new(
                "read-error",
                page_ui::error_line(format!("The automations could not be read: {error}")),
            ));
        }
        if let Some(form) = &state.form {
            let save = controls::filled()
                .is_enabled(!state.busy())
                .on_click(context.message(Message::Triggers(TriggersMsg::SaveForm)))
                .content(controls::text(
                    if state.busy() { "Saving…" } else { "Save" },
                    tokens::text::BUTTON,
                ));
            let cancel = Button::new()
                .is_enabled(!state.busy())
                .on_click(context.message(Message::Triggers(TriggersMsg::CloseForm)))
                .content("Cancel");
            let remove = form.base.as_ref().map(|base| {
                controls::destructive()
                    .is_enabled(!state.busy())
                    .horizontal_alignment(HorizontalAlignment::Left)
                    .on_click(
                        context.message(Message::Triggers(TriggersMsg::Remove(base.id.clone()))),
                    )
                    .content("Remove this automation")
            });
            let heading = if form.base.is_some() {
                "Change the automation"
            } else {
                "New automation"
            };
            items.push(KeyedView::new(
                "form",
                page_ui::panel(
                    tokens::spacing::MD,
                    vec![
                        KeyedView::new("head", page_ui::panel_head(heading, None)),
                        KeyedView::new("fields", self.automation_form(form, context)),
                        KeyedView::new(
                            "remove",
                            Border::new().maybe_content(remove.map(View::from)),
                        ),
                        KeyedView::new(
                            "actions",
                            StackPanel::new()
                                .orientation(Orientation::Horizontal)
                                .spacing(tokens::spacing::SM)
                                .horizontal_alignment(HorizontalAlignment::Right)
                                .children((save, cancel)),
                        ),
                    ],
                ),
            ));
        }
        if let Some(status) = &state.status {
            items.push(KeyedView::new(
                "status",
                page_ui::error_line(status.clone()),
            ));
        }
        let rows: Vec<KeyedView> = state
            .definition
            .iter()
            .flat_map(|definition| &definition.triggers)
            .map(|trigger| self.automation_row(trigger, context))
            .collect();
        if !rows.is_empty() {
            items.push(KeyedView::new("rows", controls::settings_card(rows)));
        } else if state.loaded() && state.form.is_none() {
            items.push(KeyedView::new(
                "none",
                page_ui::quiet(
                    "Nothing starts by itself yet. An automation gives a task or sends a message at a time or after an event.",
                ),
            ));
        }
        if state.loaded() {
            items.push(KeyedView::new("source", self.automation_source(context)));
        }
        page_ui::page("Automations", tokens::layout::READING_WIDTH, items)
    }

    /// All automations as text, for what the form does not show.
    fn automation_source(&self, context: &mut ViewContext<Self>) -> View {
        let state = &self.triggers;
        let mut card = Expander::new()
            .horizontal_alignment(HorizontalAlignment::Stretch)
            .horizontal_content_alignment(HorizontalAlignment::Stretch)
            .automation_name("Edit as text")
            .is_expanded(state.source_open)
            .on_is_expanded_changed(
                context.callback(|open| Message::Triggers(TriggersMsg::SourceToggled(open))),
            )
            .header(controls::text("Edit as text (JSON)", tokens::text::BODY));
        if state.source_open {
            let editor = TextBox::new()
                .is_enabled(!state.busy())
                .text(state.draft.clone())
                .automation_name("Automations as JSON")
                .accepts_return(true)
                .text_wrapping(TextWrapping::Wrap)
                .on_text_changed(crate::views::text_edits(
                    context.callback(|text| Message::Triggers(TriggersMsg::DraftChanged(text))),
                ));
            let save = Button::new()
                .is_enabled(!state.busy() && state.draft_revision.is_some())
                .on_click(context.message(Message::Triggers(TriggersMsg::Save)))
                .content("Save the text");
            let mut parts = vec![
                KeyedView::new("editor", editor),
                KeyedView::new("save", save),
            ];
            if state.can_reload_accepted(&self.ledger) {
                parts.push(KeyedView::new(
                    "reload",
                    Button::new()
                        .on_click(context.message(Message::Triggers(TriggersMsg::ReloadAccepted)))
                        .content("Discard my text and load the saved one"),
                ));
            }
            card = card.content(
                StackPanel::new()
                    .spacing(tokens::spacing::SM)
                    .keyed_children(parts),
            );
        }
        card.into()
    }

    fn automation_row(
        &self,
        trigger: &TriggerDefinition,
        context: &mut ViewContext<Self>,
    ) -> KeyedView {
        let state = &self.triggers;
        let name = automation_form::title(&trigger.id);
        let does = match &trigger.action {
            TriggerAction::Task { definition } => {
                let goal = definition.goal.lines().next().unwrap_or_default();
                format!("gives the task: {goal}")
            }
            TriggerAction::Message { to, .. } => format!("writes to {}", self.agent_title(to)),
        };
        let mut words = format!("{} · {does}", automation_form::when_words(trigger));
        let stopped = state
            .checkpoints
            .iter()
            .find(|checkpoint| checkpoint.trigger_id == trigger.id)
            .and_then(|checkpoint| checkpoint.disabled_reason.as_deref());
        if let Some(reason) = stopped {
            words = format!("Switched off after an error: {reason}");
        } else if let Some(status) = state.folder_run_status.get(&trigger.id) {
            words = format!("{words}\n{status}");
        }
        let idle = !state.busy();
        let mut cells: Vec<KeyedView> = Vec::new();
        if trigger.folder.is_some() {
            let basis = self.folder_run_basis();
            let clicked = basis.map_or(Message::Menu(MenuMsg::Ignored), |(root, revision)| {
                Message::Triggers(TriggersMsg::RunFolder(
                    root.clone(),
                    trigger.id.clone(),
                    revision,
                ))
            });
            cells.push(KeyedView::new(
                "run",
                Button::new()
                    .automation_name(format!("Take the folder of {name} now"))
                    .is_enabled(
                        trigger.enabled
                            && basis.is_some()
                            && idle
                            && state.folder_run_busy.is_none(),
                    )
                    .on_click(context.message(clicked))
                    .content("Run now"),
            ));
        }
        cells.push(KeyedView::new(
            "edit",
            Button::new()
                .automation_name(format!("Change {name}"))
                .is_enabled(idle)
                .on_click(context.message(Message::Triggers(TriggersMsg::Open(Some(
                    trigger.id.clone(),
                )))))
                .content("Change"),
        ));
        let id = trigger.id.clone();
        cells.push(KeyedView::new(
            "on",
            ToggleSwitch::new()
                .is_on(trigger.enabled)
                .is_enabled(idle)
                .on_content("")
                .off_content("")
                .min_width(0.0)
                .automation_name(format!("{name} is on"))
                .on_toggled(context.callback(move |on: bool| {
                    Message::Triggers(TriggersMsg::Enabled(id.clone(), on))
                })),
        ));
        KeyedView::new(
            trigger.id.clone(),
            controls::setting_row(
                &name,
                &words,
                View::from(
                    StackPanel::new()
                        .orientation(Orientation::Horizontal)
                        .spacing(tokens::spacing::SM)
                        .keyed_children(cells),
                ),
            ),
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

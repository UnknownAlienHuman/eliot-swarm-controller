//! One dialog surface and footer in a native modal host. All callers use
//! the same controls; WinUI contains Tab focus and restores it.
//! Escape closes the dialog through the content's key handler
//! ([`crate::shortcuts`]). Enter stays native and activates the focused
//! control.
use super::*;
use crate::shortcuts::{Popover, PopoverKey, Shortcut};

#[derive(Default)]
pub(super) struct Focus {
    kind: u8,
    pub(super) epoch: u64,
    pub(super) close: ElementRef<Button>,
    pub(super) primary: ElementRef<Button>,
    /// A form's first field, which takes the keyboard where Enter must not
    /// choose for the owner (the Goal dialog).
    pub(super) field: ElementRef<TextBox>,
}

/// The Goal dialog's kind ([`DesktopApp::dialog_kind`]).
const GOAL: u8 = 10;
/// The project page's assignment, transfer or note dialog.
const PROJECT: u8 = 11;
const TASK_DECISION: u8 = 12;
const WINDOW_CLOSE: u8 = 13;
const RENAME: u8 = 14;

pub(super) fn surface(
    context: &mut ViewContext<DesktopApp>,
    epoch: u64,
    title: String,
    body: View,
    footer: View,
    width: f64,
) -> ContentDialog {
    // The stock ContentDialog chrome (§18.1) is the one surface: its
    // template draws the background, stroke and corner and sets the title;
    // the body and its actions are the content. Reactor gives the dialog
    // the window's theme (its `RequestedTheme` follows the owner's
    // `ActualTheme`), so no card of our own repaints it.
    ContentDialog::new()
        .is_open(true)
        .title(&title)
        .default_button(ContentDialogButton::None)
        .on_closed(context.callback(move |_| Message::DialogClosed(epoch)))
        .content(
            // The dialog's keys: Escape closes it, before the focused
            // control sees it; anything else stays native.
            Border::new()
                .on_preview_key_down(crate::shortcuts::handler(
                    context.callback(|found: Shortcut| Message::Shell(ShellMsg::Shortcut(found))),
                ))
                .content(
                    StackPanel::new()
                        .spacing(tokens::spacing::MD)
                        .max_width(width)
                        // Reactor's ContentDialog has no automation name of its
                        // own: the content carries the title for UI Automation.
                        .automation_name(title.clone())
                        .children((
                            ScrollViewer::new()
                                .max_height(tokens::layout::DIALOG_MAX_HEIGHT)
                                .vertical_scroll_bar_visibility(ScrollBarVisibility::Auto)
                                .content(body),
                            footer,
                        )),
                ),
        )
}

pub(super) fn actions(close: View, primary: impl Into<Option<View>>) -> View {
    StackPanel::new()
        .orientation(Orientation::Horizontal)
        .horizontal_alignment(HorizontalAlignment::Right)
        .spacing(tokens::spacing::SM)
        .keyed_children(crate::views::slots([Some(close), primary.into()]))
        .into()
}

impl DesktopApp {
    pub(super) fn dialog_kind(&self) -> u8 {
        if self.closing.is_some() {
            WINDOW_CLOSE
        } else if self.handoff.open {
            1
        } else if self.menu.confirm.is_some() {
            2
        } else if self.menu.moving.is_some() {
            4
        } else if self.settings.cleanup_confirm {
            5
        } else if self.bulk.is_some() {
            6
        } else if self.link.confirm_fresh {
            7
        } else if self.inbox.confirm.is_some() {
            8
        } else if self.settings.daemon_confirm.is_some() {
            9
        } else if self.menu.renaming.is_some() {
            RENAME
        } else if self.goal.open.is_some() {
            GOAL
        } else if self.assignment.dialog.is_some() {
            PROJECT
        } else if self.task.decision_open {
            TASK_DECISION
        } else {
            0
        }
    }

    pub(super) fn sync_dialog(&mut self, context: &ComponentContext<Self>) {
        let kind = self.dialog_kind();
        if kind != self.dialog.kind {
            self.dialog.kind = kind;
            self.dialog.epoch += 1;
            if kind == 0 {
                crate::shortcuts::set_popover(Popover::None);
                if self.main == Main::Conversation {
                    self.take_focus(FocusTarget::Composer);
                } else {
                    self.take_focus(FocusTarget::Search);
                }
            } else {
                self.close_menu();
                self.close_popover();
                crate::shortcuts::set_popover(Popover::Dialog);
                self.post_dialog_focus(self.dialog.epoch, 4, context);
            }
        }
    }

    fn post_dialog_focus(&self, epoch: u64, tries: u8, context: &ComponentContext<Self>) {
        let _task = context.spawn_background(move |cancel| {
            let _ = feed::backoff(60, &|| cancel.is_cancelled());
            Message::DialogFocus(epoch, tries)
        });
    }

    pub(super) fn focus_dialog(&self, epoch: u64, tries: u8, context: &ComponentContext<Self>) {
        if matches!(self.dialog.kind, 0 | WINDOW_CLOSE | RENAME) || self.dialog.epoch != epoch {
            return;
        }
        let later = context.sender();
        let fallback = move |result: Result<bool, FocusError>| {
            if !matches!(result, Ok(true)) {
                let _ = later.send(Message::DialogFocusFallback(epoch, tries));
            }
        };
        let accepted = if matches!(self.dialog.kind, GOAL | TASK_DECISION) {
            self.dialog.field.request_focus_result(fallback)
        } else {
            self.dialog.primary.request_focus_result(fallback)
        };
        if !accepted {
            self.focus_dialog_close(epoch, tries, context);
        }
    }

    pub(super) fn focus_dialog_close(
        &self,
        epoch: u64,
        tries: u8,
        context: &ComponentContext<Self>,
    ) {
        if self.dialog.kind == 0 || self.dialog.epoch != epoch {
            return;
        }
        let later = context.sender();
        let accepted = self.dialog.close.request_focus_result(move |result| {
            if !matches!(result, Ok(true)) && tries > 0 {
                let _ = later.send(Message::DialogFocus(epoch, tries - 1));
            }
        });
        if !accepted && tries > 0 {
            self.post_dialog_focus(epoch, tries - 1, context);
        }
    }

    pub(super) fn dialog_key(&mut self, key: PopoverKey, context: &ComponentContext<Self>) {
        if key != PopoverKey::Escape {
            return;
        }
        match self.dialog_kind() {
            1 => self.handoff_update(handoff_ui::HandoffMsg::Closed, context),
            2 => self.menu_update(MenuMsg::Confirmed(false), context),
            4 => self.move_update(MoveMsg::Closed, context),
            5 => self.settings_update(SettingsMsg::CleanupConfirmed(false), context),
            6 => {
                let message = match self.bulk.as_ref().map(|dialog| dialog.phase) {
                    Some(bulk_ui::Phase::Running { .. }) => BulkMsg::Stop,
                    Some(bulk_ui::Phase::Done) => BulkMsg::Closed,
                    _ => BulkMsg::Confirmed(false),
                };
                self.bulk_update(message, context);
            }
            7 => self.fresh_confirmed(false, context),
            8 => self.inbox_update(inbox_ui::InboxMsg::BulkConfirmed(false), context),
            9 => self.settings_update(SettingsMsg::DaemonConfirmed(false), context),
            RENAME => self.menu.renaming = None,
            GOAL => self.goal_update(goal_ui::GoalMsg::Closed, context),
            PROJECT => self.assign_update(assignment_ui::AssignMsg::Closed, context),
            TASK_DECISION => {
                self.task_update(task_ui::TaskMsg::CloseDecision(self.dialog.epoch), context)
            }
            WINDOW_CLOSE if !self.close_busy => self.closing = None,
            _ => {}
        }
    }

    /// A new name for a chat or a project, or a chat's tags.
    pub(super) fn rename_dialog(&self, context: &mut ViewContext<Self>) -> Option<ContentDialog> {
        let (target, typed) = self.menu.renaming.as_ref()?;
        let field = |index: usize, text: &str| {
            TextBox::new()
                .text(text)
                .on_text_changed(crate::views::text_edits(
                    context.callback(move |text| Message::Menu(MenuMsg::TagChanged(index, text))),
                ))
        };
        let (title, fields): (_, Vec<View>) = if matches!(target, menu_ui::Target::Tags(_)) {
            let tags = &self.menu.tag_fields;
            let mut fields: Vec<View> = tags
                .iter()
                .enumerate()
                .map(|(index, tag)| {
                    let field = field(index, tag).automation_name(format!("Tag {}", index + 1));
                    if index == 0 {
                        field.element_ref(&self.menu.rename_ref).into()
                    } else {
                        field.into()
                    }
                })
                .collect();
            let new = field(tags.len(), "")
                .placeholder_text("New tag")
                .automation_name("New tag");
            fields.push(if tags.is_empty() {
                new.element_ref(&self.menu.rename_ref).into()
            } else {
                new.into()
            });
            ("Tags", fields)
        } else {
            let name = TextBox::new()
                .element_ref(&self.menu.rename_ref)
                .text(typed)
                .automation_name("Name")
                .on_text_changed(crate::views::text_edits(
                    context.callback(|text| Message::Menu(MenuMsg::RenameChanged(text))),
                ));
            ("Rename", vec![name.into()])
        };
        Some(
            ContentDialog::new()
                .is_open(true)
                .title(title)
                .primary_button_text("Save")
                .close_button_text("Cancel")
                .default_button(ContentDialogButton::Primary)
                .on_closed(context.callback(|answer| {
                    Message::Menu(if answer == ContentDialogResult::Primary {
                        MenuMsg::RenameCommitted
                    } else {
                        MenuMsg::RenameCancelled
                    })
                }))
                .content(
                    StackPanel::new()
                        .spacing(tokens::spacing::SM)
                        .keyed_children(
                            fields.into_iter().enumerate().map(|(index, field)| {
                                KeyedView::new(format!("field:{index}"), field)
                            }),
                        ),
                ),
        )
    }

    pub(super) fn window_close_dialog(
        &self,
        context: &mut ViewContext<DesktopApp>,
    ) -> Option<ContentDialog> {
        let reply = self.closing.as_ref()?;
        let dialog = ContentDialog::new()
            .is_open(true)
            .title("Close Swarm?")
            .default_button(ContentDialogButton::Close)
            .close_button_text("Cancel")
            .on_closed(context.callback(Message::WindowChoice));
        let (dialog, text) = match reply {
            Err(e) => (dialog.primary_button_text("Close window anyway"), e.clone()),
            Ok(work) => {
                let dialog = dialog
                    .primary_button_text("Keep working in the background")
                    .secondary_button_text("Stop work and close");
                // Stop compares the full list, including generations and turns.
                // Shorten only the labels, keeping separators inside titles.
                let work = work
                    .iter()
                    .map(|item| match item.split_once(" · ") {
                        Some((kind @ ("Attempt" | "Check" | "Integration"), task)) => task
                            .rsplit_once(" · Task ")
                            .map_or(kind, |(title, _)| title),
                        Some((label, _)) if label.starts_with("Queued ") => label,
                        _ => item
                            .rsplit_once(" · ")
                            .map_or(item.as_str(), |(name, _)| name),
                    })
                    .collect::<Vec<_>>();
                let text = format!(
                    "Swarm will work through the queue and exit after 30 idle seconds. Stopped Tasks stay paused until you resume them.\n• {}",
                    work.join("\n• ")
                );
                (dialog, text)
            }
        };
        let body = controls::body(text).text_wrapping(TextWrapping::Wrap);
        let scroll = ScrollViewer::new().max_height(tokens::layout::DIALOG_MAX_HEIGHT);
        Some(dialog.content(scroll.content(body)))
    }
}

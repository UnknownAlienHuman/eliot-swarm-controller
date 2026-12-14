//! The committed Task detail, entered from a Project or the Owner Inbox.

use super::*;
use eliot_core::{
    AcceptedRouteBinding, AttemptRole, AttemptStatus, ErrorCode, NativeWorkEvidence,
    api::{
        OwnerAction, OwnerDecideRequest, OwnerInboxItemRef, TaskGateState, TaskGateSubject,
        TaskGateView, TaskGetResponse, TaskInterruptRequest, TaskStatus, TaskSteerRequest,
        TaskStopStatus, TaskTurnAction, TaskTurnControlGetRequest, TaskTurnControlReceipt,
        TaskTurnControlState,
    },
};

#[derive(Clone, Debug)]
pub(super) enum TaskMsg {
    Open(String),
    Loaded(u64, Box<Fallible<TaskGetResponse>>),
    Refresh,
    Choose(OwnerInboxItemRef, OwnerAction),
    Input(u64, String),
    Apply(u64),
    CloseDecision(u64),
    TurnText(String, String),
    ControlTurn(TurnTarget, TaskTurnAction),
    RetryTurnControl(String, String),
    ReadTurnReceipt,
    TurnReceipt(
        String,
        String,
        bool,
        Box<MutationResult<TaskTurnControlReceipt>>,
    ),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TurnTarget {
    task: String,
    rev: i64,
    generation: i64,
    attempt: String,
}

struct TurnOperation {
    id: String,
    target: TurnTarget,
    action: TaskTurnAction,
    busy: bool,
    unconfirmed: bool,
    receipt: Option<TaskTurnControlReceipt>,
    error: Option<String>,
}

impl TurnOperation {
    fn waiting(&self) -> bool {
        self.receipt.as_ref().map_or(self.unconfirmed, |receipt| {
            matches!(
                receipt.state,
                TaskTurnControlState::Unknown | TaskTurnControlState::Queued
            )
        })
    }

    fn blocks_control(&self) -> bool {
        self.busy || self.waiting()
    }

    fn can_retry(&self) -> bool {
        !self.busy && self.unconfirmed && self.receipt.is_none()
    }
}

struct TaskDraft {
    item: OwnerInboxItemRef,
    action: OwnerAction,
    field: String,
    text: String,
}

#[derive(Default)]
pub(super) struct TaskState {
    pub(super) id: String,
    seq: u64,
    refresh: feed::Refresh,
    snapshot: Option<TaskGetResponse>,
    error: Option<String>,
    draft: Option<TaskDraft>,
    pub(super) decision_open: bool,
    turn_text: String,
    turn_operations: HashMap<String, TurnOperation>,
}

impl TaskState {
    fn turn_target(&self) -> Option<TurnTarget> {
        let snapshot = self.snapshot.as_ref()?;
        let task = &snapshot.task;
        let attempt = snapshot.attempt.as_ref()?;
        (attempt.status == AttemptStatus::Running
            && attempt.authorized_rev == task.rev
            && attempt
                .role
                .matches_task(task.status, task.held_reason.as_deref()))
        .then(|| TurnTarget {
            task: task.task_id.clone(),
            rev: task.rev,
            generation: attempt.r#gen,
            attempt: attempt.id.clone(),
        })
    }
}

impl DesktopApp {
    /// Events, recovery and explicit refresh all read the same confirmed
    /// projections. Only pending operation IDs need separate receipt reads.
    pub(super) fn refresh_owner_views(&mut self, tasks: bool, context: &ComponentContext<Self>) {
        if tasks {
            match self.main {
                Main::Project => self.resnapshot_project_tasks(context),
                Main::Task => self.refresh_task(context),
                _ => {}
            }
        }
        if self.main == Main::Inbox {
            self.refresh_inbox_page(context);
        }
        self.read_inbox_counts(context);
        if tasks || self.main == Main::Inbox {
            self.read_pending_decisions(context);
        }
    }

    fn refresh_task(&mut self, context: &ComponentContext<Self>) {
        self.read_task_detail(context);
        if self
            .task
            .turn_operations
            .get(&self.task.id)
            .is_some_and(TurnOperation::waiting)
        {
            self.read_task_turn_receipt(context);
        }
    }

    pub(super) fn visit_task(&mut self, id: String, context: &ComponentContext<Self>) {
        self.close_popover();
        if self.panel != Panel::Closed {
            self.close_panel();
        }
        if self.task.id != id {
            self.task = TaskState {
                id,
                seq: self.task.seq,
                turn_operations: std::mem::take(&mut self.task.turn_operations),
                ..TaskState::default()
            };
        }
        if self.main != Main::Task {
            self.main = Main::Task;
            self.reprime_fields(context);
        }
        self.refresh_task(context);
    }

    pub(super) fn read_task_detail(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        if !self.task.refresh.begin() {
            return;
        }
        self.task.seq += 1;
        let (seq, id) = (self.task.seq, self.task.id.clone());
        self.spawn_read(context, move || {
            let result = client::block_on(config_client::task_detail(&data_dir, id))
                .map_err(|error| error.user_message());
            ShellMsg::Task(TaskMsg::Loaded(seq, Box::new(result)))
        });
    }

    pub(super) fn task_update(&mut self, message: TaskMsg, context: &ComponentContext<Self>) {
        match message {
            TaskMsg::Open(id) => self.visit_task(id, context),
            TaskMsg::Refresh => {
                self.refresh_task(context);
                self.read_pending_decisions(context);
            }
            TaskMsg::Choose(item, action) => {
                if self.task.decision_open
                    || !self.task_has_choice(&item, &action)
                    || self.decision_waiting(&item, &action.choice)
                {
                    return;
                }
                let field = decision_input(&action);
                if field.is_some() || action.confirmation.is_some() {
                    let field = field.unwrap_or_default();
                    let text = self
                        .task
                        .draft
                        .as_ref()
                        .filter(|draft| {
                            draft.item == item && draft.action == action && draft.field == field
                        })
                        .map(|draft| draft.text.clone())
                        .or_else(|| {
                            (field == "goal")
                                .then(|| {
                                    self.task
                                        .snapshot
                                        .as_ref()?
                                        .detail
                                        .as_ref()?
                                        .edit_goal
                                        .clone()
                                })
                                .flatten()
                        })
                        .unwrap_or_default();
                    self.task.draft = Some(TaskDraft {
                        item,
                        action,
                        field,
                        text,
                    });
                    self.task.decision_open = true;
                } else {
                    self.submit_task_choice(item, action.choice, None, context);
                }
            }
            TaskMsg::Input(epoch, text) => {
                if !self.task_decision_is_current(epoch) {
                    return;
                }
                if let Some(draft) = &mut self.task.draft {
                    draft.text = text;
                }
            }
            TaskMsg::Apply(epoch) => {
                if !self.task_decision_is_current(epoch) {
                    return;
                }
                let Some(draft) = self
                    .task
                    .draft
                    .as_ref()
                    .filter(|draft| self.valid_task_draft(draft))
                else {
                    return;
                };
                let args = (!draft.field.is_empty())
                    .then(|| serde_json::json!({&draft.field: &draft.text}));
                let (item, choice) = (draft.item.clone(), draft.action.choice.clone());
                self.task.decision_open = false;
                self.submit_task_choice(item, choice, args, context);
            }
            TaskMsg::CloseDecision(epoch) => {
                if self.task_decision_is_current(epoch) {
                    self.task.decision_open = false;
                }
            }
            TaskMsg::TurnText(id, text) => {
                if id == self.task.id {
                    self.task.turn_text = text;
                }
            }
            TaskMsg::ControlTurn(target, action) => self.control_task_turn(target, action, context),
            TaskMsg::RetryTurnControl(task, id) => {
                if task == self.task.id
                    && let Some(operation) = self.task.turn_operations.get(&task)
                    && operation.id == id
                    && operation.can_retry()
                    && let Ok(data_dir) = self.data_dir.clone()
                {
                    self.send_task_turn_control(data_dir, &task, context);
                }
            }
            TaskMsg::ReadTurnReceipt => self.read_task_turn_receipt(context),
            TaskMsg::TurnReceipt(task, id, readback, result) => {
                let Some(operation) = self
                    .task
                    .turn_operations
                    .get_mut(&task)
                    .filter(|op| op.id == id)
                else {
                    return;
                };
                operation.busy = false;
                match *result {
                    Ok(receipt) => {
                        if task == self.task.id
                            && let TaskTurnAction::Steer { text } = &operation.action
                            && *text == self.task.turn_text
                            && matches!(
                                receipt.state,
                                TaskTurnControlState::Applied | TaskTurnControlState::Queued
                            )
                        {
                            self.task.turn_text.clear();
                        }
                        operation.unconfirmed = false;
                        operation.receipt = Some(receipt);
                        operation.error = None;
                    }
                    Err(error) => {
                        if !readback && operation.unconfirmed {
                            // Store replay precedes the age check. An expired
                            // same-ID retry cannot admit a new operation.
                            operation.unconfirmed = error.code != ErrorCode::IdExpired;
                        } else if !readback {
                            operation.unconfirmed = error.failure_where.as_deref()
                                != Some("client.rpc.before_send")
                                && crate::live::classify(&error.code)
                                    != crate::live::ErrorClass::Refused;
                        }
                        operation.error = Some(
                            if readback
                                && operation.unconfirmed
                                && error.code == ErrorCode::NotFound
                            {
                                "No receipt yet. You can retry the original operation.".into()
                            } else {
                                error.user_message()
                            },
                        );
                    }
                }
                if !readback && task == self.task.id && self.main == Main::Task {
                    self.read_task_detail(context);
                }
            }

            TaskMsg::Loaded(seq, result) if seq == self.task.seq => {
                let again = self.task.refresh.finish();
                match *result {
                    Ok(snapshot) => {
                        self.task.snapshot = Some(snapshot);
                        self.task.error = None;
                    }
                    Err(error) => self.task.error = Some(error),
                }
                if again {
                    self.read_task_detail(context);
                }
            }
            TaskMsg::Loaded(..) => {}
        }
    }

    fn control_task_turn(
        &mut self,
        target: TurnTarget,
        action: TaskTurnAction,
        context: &ComponentContext<Self>,
    ) {
        if self.task.refresh.busy()
            || self.task.error.is_some()
            || self.task.turn_target().as_ref() != Some(&target)
            || self
                .task
                .turn_operations
                .get(&target.task)
                .is_some_and(TurnOperation::blocks_control)
        {
            return;
        }
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let task_id = target.task.clone();
        self.task.turn_operations.insert(
            task_id.clone(),
            TurnOperation {
                id: client::new_mutation_id(),
                target,
                action,
                busy: false,
                unconfirmed: false,
                receipt: None,
                error: None,
            },
        );
        self.send_task_turn_control(data_dir, &task_id, context);
    }

    fn send_task_turn_control(
        &mut self,
        data_dir: std::path::PathBuf,
        task_id: &str,
        context: &ComponentContext<Self>,
    ) {
        let Some(operation) = self.task.turn_operations.get_mut(task_id) else {
            return;
        };
        operation.busy = true;
        let id = operation.id.clone();
        let target = operation.target.clone();
        let action = operation.action.clone();
        let _task = context.spawn_background(move |_| {
            let result = client::block_on(async {
                match action {
                    TaskTurnAction::Steer { text } => {
                        client::call(
                            &data_dir,
                            &TaskSteerRequest {
                                id: id.clone(),
                                task_id: target.task.clone(),
                                expected_rev: target.rev,
                                r#gen: target.generation,
                                attempt_id: target.attempt,
                                text,
                            },
                        )
                        .await
                    }
                    TaskTurnAction::Interrupt => {
                        client::call(
                            &data_dir,
                            &TaskInterruptRequest {
                                id: id.clone(),
                                task_id: target.task.clone(),
                                expected_rev: target.rev,
                                r#gen: target.generation,
                                attempt_id: target.attempt,
                            },
                        )
                        .await
                    }
                }
            });
            Message::Shell(ShellMsg::Task(TaskMsg::TurnReceipt(
                target.task,
                id,
                false,
                Box::new(result),
            )))
        });
    }

    fn read_task_turn_receipt(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let task_id = self.task.id.clone();
        let Some(operation) = self
            .task
            .turn_operations
            .get_mut(&task_id)
            .filter(|op| !op.busy)
        else {
            return;
        };
        let request = TaskTurnControlGetRequest {
            task_id,
            op_id: operation.id.clone(),
        };
        operation.busy = true;
        let _task = context.spawn_background(move |_| {
            let result = client::block_on(client::call(&data_dir, &request));
            Message::Shell(ShellMsg::Task(TaskMsg::TurnReceipt(
                request.task_id,
                request.op_id,
                true,
                Box::new(result),
            )))
        });
    }

    fn task_decision_is_current(&self, epoch: u64) -> bool {
        self.task.decision_open && self.dialog.epoch == epoch
    }

    fn task_has_choice(&self, item: &OwnerInboxItemRef, action: &OwnerAction) -> bool {
        !self.task.refresh.busy()
            && self.task.error.is_none()
            && self
                .task
                .snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.detail.as_ref())
                .is_some_and(|detail| {
                    detail
                        .decisions
                        .iter()
                        .any(|group| group.item == *item && group.choices.contains(action))
                })
    }

    fn valid_task_draft(&self, draft: &TaskDraft) -> bool {
        self.task_has_choice(&draft.item, &draft.action)
            && (draft.field.is_empty()
                || (!draft.text.trim().is_empty()
                    && draft.text.len()
                        <= if draft.field == "goal" {
                            12 * 1024
                        } else {
                            eliot_core::api::MAX_TASK_REASON_BYTES
                        }))
            && !self.decision_waiting(&draft.item, &draft.action.choice)
    }

    fn submit_task_choice(
        &mut self,
        item: OwnerInboxItemRef,
        choice: String,
        args: Option<serde_json::Value>,
        context: &ComponentContext<Self>,
    ) {
        self.begin_decisions(
            vec![OwnerDecideRequest {
                id: client::new_mutation_id(),
                item,
                choice,
                args,
            }],
            Some(self.task.id.clone()),
            context,
        );
    }

    pub(super) fn task_decision_dialog(
        &self,
        context: &mut ViewContext<Self>,
    ) -> Option<ContentDialog> {
        let draft = self
            .task
            .draft
            .as_ref()
            .filter(|_| self.task.decision_open)?;
        let title = crate::ui::inbox_ui::choice_words(&draft.action.choice);
        let field = if draft.field == "goal" {
            "Goal"
        } else {
            "Reason"
        };
        let note = if !self.task_has_choice(&draft.item, &draft.action) {
            "This action changed. Close this dialog and choose again from the current Task."
        } else if let Some(confirmation) = &draft.action.confirmation {
            confirmation
        } else if draft.field == "goal" {
            "Save a new Task revision with this goal."
        } else {
            "Enter the reason for this decision."
        };
        let epoch = self.dialog.epoch;
        let input = (!draft.field.is_empty()).then(|| {
            controls::field()
                .element_ref(&self.dialog.field)
                .header(controls::secondary(field))
                .automation_name(field)
                .accepts_return(true)
                .text_wrapping(TextWrapping::Wrap)
                .min_height(tokens::layout::GOAL_TEXT_MIN_HEIGHT)
                .max_height(tokens::layout::GOAL_TEXT_MAX_HEIGHT)
                .text(draft.text.clone())
                .on_text_changed(crate::views::text_edits(context.callback(move |text| {
                    Message::Shell(ShellMsg::Task(TaskMsg::Input(epoch, text)))
                })))
                .into()
        });
        let body = StackPanel::new()
            .spacing(tokens::spacing::MD)
            .keyed_children(crate::views::slots([Some(wrapped(note)), input]));
        let close = controls::outlined()
            .element_ref(&self.dialog.close)
            .on_click(
                context.message(Message::Shell(ShellMsg::Task(TaskMsg::CloseDecision(
                    epoch,
                )))),
            )
            .content(controls::label("Close"));
        let apply = controls::filled()
            .element_ref(&self.dialog.primary)
            .is_enabled(self.valid_task_draft(draft))
            .on_click(context.message(Message::Shell(ShellMsg::Task(TaskMsg::Apply(epoch)))))
            .content(controls::label(if draft.field == "goal" {
                "Save goal"
            } else {
                &title
            }));
        Some(dialog_ui::surface(
            context,
            epoch,
            title,
            body.into(),
            dialog_ui::actions(close.into(), Some(apply.into())),
            tokens::page::WIDTH,
        ))
    }

    pub(super) fn task_view(&self, context: &mut ViewContext<Self>) -> View {
        let state = &self.task;
        let title = state
            .snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.task.title.clone())
            .unwrap_or_else(|| format!("Task {}", state.id));
        let refresh = context.message(Message::Shell(ShellMsg::Task(TaskMsg::Refresh)));
        let mut items = vec![KeyedView::new(
            "header",
            page_ui::toolbar(
                page_ui::title(title),
                vec![KeyedView::new(
                    "refresh",
                    controls::outlined()
                        .is_enabled(!state.refresh.busy())
                        .on_click(refresh.clone())
                        .content(controls::label("Refresh")),
                )],
            ),
        )];
        if let Some(error) = &state.error {
            items.push(KeyedView::new(
                "error",
                page_ui::read_failed(error, "Retry", !state.refresh.busy(), refresh),
            ));
        }
        if let Some(turn_controls) = self.task_turn_view(context) {
            items.push(KeyedView::new("turn-controls", turn_controls));
        }
        if let Some(snapshot) = &state.snapshot {
            if let Some(recovery) = self.decision_recovery_panel(Some(&state.id), context) {
                items.push(KeyedView::new("decision-recovery", recovery));
            }
            if let Some(enabled) = self.pending_task_read_enabled(&state.id) {
                items.push(KeyedView::new(
                    "pending-decision",
                    controls::outlined()
                        .is_enabled(enabled)
                        .on_click(context.message(Message::Inbox(inbox_ui::InboxMsg::ReadPending)))
                        .content(controls::label("Read pending decisions")),
                ));
            }
            if let Some(result) = self.inbox.decision_summary(Some(&state.id)) {
                items.push(KeyedView::new("decision-result", wrapped(&result)));
            }
            if let Some(detail) = &snapshot.detail {
                let mut controls = Vec::new();
                for group in &detail.decisions {
                    if let Some(evidence) = &group.detail {
                        controls.push(KeyedView::new(
                            format!("{}:evidence", group.item.subject),
                            wrapped(evidence),
                        ));
                    }
                    // One group's choices side by side, as a toolbar row.
                    let mut buttons = Vec::new();
                    for action in &group.choices {
                        let key = group.item.clone();
                        let chosen = action.clone();
                        let mut label = crate::ui::inbox_ui::choice_words(&action.choice);
                        if decision_input(action).is_some() || action.confirmation.is_some() {
                            label.push('…');
                        }
                        if let Some(gate) = action.args["gate_id"].as_str() {
                            label.push_str(&format!(" ({gate})"));
                        }
                        buttons.push(KeyedView::new(
                            format!("{}:{}", group.item.subject, action.choice),
                            controls::outlined()
                                .is_enabled(
                                    self.task_has_choice(&key, action)
                                        && !self.decision_waiting(&key, &action.choice),
                                )
                                .on_click(context.message(Message::Shell(ShellMsg::Task(
                                    TaskMsg::Choose(key, chosen),
                                ))))
                                .content(controls::label(&label)),
                        ));
                    }
                    if !buttons.is_empty() {
                        controls.push(KeyedView::new(
                            format!("{}:choices", group.item.subject),
                            StackPanel::new()
                                .orientation(Orientation::Horizontal)
                                .spacing(tokens::spacing::SM)
                                .keyed_children(buttons),
                        ));
                    }
                }
                if !controls.is_empty() {
                    items.push(KeyedView::new(
                        "actions",
                        page_ui::panel(tokens::spacing::SM, controls),
                    ));
                }
            }
            items.extend(task_sections(snapshot));
        } else if state.refresh.busy() {
            items.push(KeyedView::new("loading", page_ui::quiet("Reading Task…")));
        }
        page_ui::page("Task detail", tokens::page::WIDTH, items)
    }

    fn task_turn_view(&self, context: &mut ViewContext<Self>) -> Option<View> {
        let state = &self.task;
        let operation = state.turn_operations.get(&state.id);
        let mut rows = Vec::new();
        if let Some(target) = state.turn_target() {
            let enabled = !state.refresh.busy()
                && state.error.is_none()
                && !operation.is_some_and(TurnOperation::blocks_control);
            let task_id = state.id.clone();
            rows.push(KeyedView::new(
                "steer-text",
                controls::field()
                    .header(controls::secondary("Steer Task turn"))
                    .automation_name("Steer Task turn")
                    .is_enabled(enabled)
                    .text(state.turn_text.clone())
                    .on_text_changed(crate::views::text_edits(context.callback(move |text| {
                        Message::Shell(ShellMsg::Task(TaskMsg::TurnText(task_id.clone(), text)))
                    }))),
            ));
            rows.push(KeyedView::new(
                "steer",
                controls::outlined()
                    .is_enabled(
                        enabled
                            && !state.turn_text.trim().is_empty()
                            && state.turn_text.len() <= eliot_core::limits::MAX_TEXT_BYTES,
                    )
                    .on_click(context.message(Message::Shell(ShellMsg::Task(
                        TaskMsg::ControlTurn(
                            target.clone(),
                            TaskTurnAction::Steer {
                                text: state.turn_text.clone(),
                            },
                        ),
                    ))))
                    .content(controls::label("Steer turn")),
            ));
            rows.push(KeyedView::new(
                "interrupt",
                controls::outlined()
                    .is_enabled(enabled)
                    .on_click(context.message(Message::Shell(ShellMsg::Task(
                        TaskMsg::ControlTurn(target, TaskTurnAction::Interrupt),
                    ))))
                    .content(controls::label("Interrupt turn")),
            ));
        }
        if let Some(operation) = operation {
            let status = match &operation.receipt {
                Some(receipt) => match receipt.state {
                    TaskTurnControlState::Applied => "Applied",
                    TaskTurnControlState::Queued => "Queued for an eligible turn",
                    TaskTurnControlState::Refused => "Refused",
                    TaskTurnControlState::Unsupported => "Unsupported by the current harness",
                    TaskTurnControlState::Unknown => "Outcome unknown",
                },
                None if operation.busy => "Waiting for receipt",
                None if operation.unconfirmed => "Outcome unknown",
                None => "Refused",
            };
            let label = if matches!(operation.action, TaskTurnAction::Steer { .. }) {
                "Steer"
            } else {
                "Interrupt"
            };
            rows.push(kv(
                "operation",
                "Turn control",
                &format!("{label} · {status}"),
            ));
            rows.push(kv("control-id", "Operation ID", &operation.id));
            if let Some(receipt) = &operation.receipt {
                rows.push(kv("turn-id", "Native turn ID", &receipt.turn_id));
                if let Some(outcome) = receipt.terminal_outcome {
                    rows.push(kv(
                        "turn-outcome",
                        "Turn outcome",
                        &eliot_core::reason_words(outcome.as_str()),
                    ));
                }
            }
            if let Some(error) = &operation.error {
                rows.push(KeyedView::new("receipt-error", wrapped(error)));
            }
            if operation.can_retry() {
                rows.push(KeyedView::new(
                    "retry-turn-control",
                    controls::outlined()
                        .on_click(context.message(Message::Shell(ShellMsg::Task(
                            TaskMsg::RetryTurnControl(state.id.clone(), operation.id.clone()),
                        ))))
                        .content(controls::label("Retry original operation")),
                ));
            }
            if operation.unconfirmed || operation.receipt.is_some() {
                rows.push(KeyedView::new(
                    "read-receipt",
                    controls::outlined()
                        .is_enabled(!operation.busy)
                        .on_click(
                            context
                                .message(Message::Shell(ShellMsg::Task(TaskMsg::ReadTurnReceipt))),
                        )
                        .content(controls::label("Read turn receipt")),
                ));
            }
        }
        (!rows.is_empty()).then(|| page_ui::panel(tokens::spacing::SM, rows))
    }
}

pub(super) fn status_label(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Ready => "Ready",
        TaskStatus::Claimed => "Claimed",
        TaskStatus::Running => "Running",
        TaskStatus::Checking => "Checking",
        TaskStatus::Review => "In review",
        TaskStatus::Queued => "Queued for publication",
        TaskStatus::Integrating => "Publishing",
        TaskStatus::Held => "Held",
        TaskStatus::Done => "Done",
        TaskStatus::Cancelled => "Cancelled",
    }
}

fn task_sections(snapshot: &TaskGetResponse) -> Vec<KeyedView> {
    let task = &snapshot.task;
    let mut items = vec![KeyedView::new(
        "state",
        page_ui::panel(
            tokens::spacing::SM,
            vec![
                kv("state", "State", status_label(task.status)),
                kv("project", "Project", &task.project_id),
                kv("revision", "Revision", &task.rev.to_string()),
                kv("id", "Task ID", &task.task_id),
            ],
        ),
    )];
    let Some(detail) = &snapshot.detail else {
        return items;
    };
    if let Some(wait) = &detail.wait {
        let reason = match wait.reason.as_str() {
            "gate:merge" | "integration_owner_gate" => "Main publication Gate".to_owned(),
            reason => eliot_core::reason_words(reason),
        };
        let mut lines = vec![
            KeyedView::new("head", page_ui::heading("Next action")),
            kv("reason", "Reason", &reason),
            KeyedView::new("next", wrapped(&wait.next_step)),
        ];
        if let Some(at) = wait.next_at_ms {
            lines.push(kv("due", "Due", &crate::config_view::local_time(at)));
        }
        if let Some(action) = &wait.owner_action {
            lines.push(kv("owner", "Owner action", action));
        }
        items.push(KeyedView::new(
            "next",
            page_ui::panel(tokens::spacing::SM, lines),
        ));
    }
    let mut attempt = vec![KeyedView::new("head", page_ui::heading("Attempt"))];
    if let Some(current) = &snapshot.attempt {
        attempt.extend([
            kv(
                "role",
                "Role",
                match current.role {
                    AttemptRole::Executor => "Executor",
                    AttemptRole::Reviewer => "Reviewer",
                    AttemptRole::Analyst => "Analyst",
                    AttemptRole::Manager => "Manager",
                },
            ),
            kv(
                "status",
                "State",
                match current.status {
                    AttemptStatus::Starting => "Starting",
                    AttemptStatus::Running => "Running",
                    AttemptStatus::Stopping => "Stopping",
                    AttemptStatus::Stopped => "Stopped",
                    AttemptStatus::Lost => "Lost",
                    AttemptStatus::Parked => "Parked",
                },
            ),
            kv("model", "Model", &current.route_binding.model),
            kv("generation", "Generation", &current.r#gen.to_string()),
            kv(
                "revision",
                "Authorized revision",
                &current.authorized_rev.to_string(),
            ),
            kv(
                "native",
                "Native work",
                match current.native_work {
                    NativeWorkEvidence::NotObserved => "Not observed",
                    NativeWorkEvidence::ConfirmedAbsent => "Confirmed absent",
                    NativeWorkEvidence::Observed => "Observed",
                    NativeWorkEvidence::Unknown => "Unknown",
                },
            ),
            kv("id", "Attempt ID", &current.id),
        ]);
    } else {
        attempt.push(KeyedView::new(
            "empty",
            page_ui::quiet("No current Attempt."),
        ));
    }
    items.push(KeyedView::new(
        "attempt",
        page_ui::panel(tokens::spacing::SM, attempt),
    ));
    if let Some(stop) = &detail.stop {
        let mut lines = vec![
            KeyedView::new("head", page_ui::heading("Stop")),
            kv("operation", "Operation", &stop.scope.op_id),
            kv("status", "State", stop_label(stop.status)),
            kv("attempt", "Attempt ID", &stop.scope.attempt_id),
            kv("rev", "Revision", &stop.scope.rev.to_string()),
        ];
        if let Some(reason) = &stop.reason {
            lines.push(kv("reason", "Reason", &eliot_core::reason_words(reason)));
        }
        if let Some(at) = stop.proof_at_ms {
            lines.push(kv(
                "proof",
                "Custody evidence",
                &crate::config_view::local_time(at),
            ));
        }
        items.push(KeyedView::new(
            "stop",
            page_ui::panel(tokens::spacing::SM, lines),
        ));
    }
    items.push(task_usage_panel(&detail.usage));
    items.push(task_history_panel(&detail.history));
    if let Some(gate) = &detail.gate {
        items.push(KeyedView::new("gate", gate_panel(gate)));
    }
    items.push(KeyedView::new(
        "brief",
        page_ui::panel(
            tokens::spacing::SM,
            vec![
                KeyedView::new("head", page_ui::heading("Task brief")),
                KeyedView::new("text", wrapped(&snapshot.text)),
            ],
        ),
    ));
    if snapshot.next_offset.is_some() {
        items.push(KeyedView::new(
            "bounded",
            page_ui::quiet("Showing the first page of the Task brief."),
        ));
    }
    items
}

fn task_history_panel(history: &eliot_core::api::TaskAttemptHistoryView) -> KeyedView {
    let mut lines = vec![KeyedView::new(
        "head",
        page_ui::heading("Retained Attempt history"),
    )];
    if history.attempts.is_empty() {
        lines.push(KeyedView::new(
            "empty",
            page_ui::quiet("No retained Attempt history."),
        ));
    }
    for attempt in &history.attempts {
        lines.push(kv(
            &format!("attempt-{}", attempt.attempt_id),
            "Attempt",
            &format!(
                "{} · generation {} · revision {} · {:?} · {:?}",
                attempt.attempt_id,
                attempt.generation,
                attempt.authorized_rev,
                attempt.role,
                attempt.status,
            ),
        ));
        if let Some(scope) = &attempt.native_scope {
            lines.push(kv(
                &format!("native-scope-{}", attempt.attempt_id),
                "Native scope",
                scope,
            ));
        }
        if let Some(reference) = &attempt.native_ref {
            lines.push(kv(
                &format!("native-ref-{}", attempt.attempt_id),
                "Registered native ref",
                reference,
            ));
        }
        for receipt in &attempt.source_receipts {
            lines.push(kv(
                &format!(
                    "source-receipt-{}-{}",
                    attempt.attempt_id, receipt.scope.op_id
                ),
                "Runtime source receipt",
                &format!(
                    "Task {} · revision {} · generation {} · Attempt {} · operation {} · cursor {} · batch {} · digest {} · Events {}–{}",
                    receipt.scope.task,
                    receipt.scope.rev,
                    receipt.scope.r#gen,
                    receipt.scope.attempt_id,
                    receipt.scope.op_id,
                    receipt.cursor.as_deref().unwrap_or("unknown"),
                    receipt.batch_id.as_deref().unwrap_or("unknown"),
                    receipt.digest_hex.as_deref().unwrap_or("unknown"),
                    receipt.first_seq.map_or_else(|| "unknown".to_owned(), |seq| seq.to_string()),
                    receipt.last_seq.map_or_else(|| "unknown".to_owned(), |seq| seq.to_string()),
                ),
            ));
        }
        if attempt.source_receipts_truncated {
            lines.push(KeyedView::new(
                format!("source-receipts-truncated-{}", attempt.attempt_id),
                page_ui::quiet("Earlier Runtime source receipts are omitted."),
            ));
        }
        for turn in &attempt.turns {
            lines.push(kv(
                &format!("turn-{}", turn.event_seq),
                "Turn receipt",
                &format!(
                    "{} · revision {} · Runtime {} · operation {} · Event {} · {} / {}",
                    turn.turn_id,
                    turn.task_rev,
                    turn.runtime_id,
                    turn.op_id,
                    turn.event_seq,
                    turn.source,
                    turn.kind,
                ),
            ));
        }
        if attempt.turns_truncated {
            lines.push(KeyedView::new(
                format!("turns-truncated-{}", attempt.attempt_id),
                page_ui::quiet("Earlier turn receipts are omitted."),
            ));
        }
        for wip in &attempt.stop_wips {
            lines.push(kv(
                &format!("stop-wip-{}-{}", attempt.attempt_id, wip.scope.op_id),
                "Stop-time WIP",
                &format!(
                    "{:?} · {:?} · {} · parent {} · commit {} · {}",
                    wip.status,
                    wip.proof_kind,
                    crate::config_view::local_time(wip.settled_at_ms),
                    wip.parent_oid,
                    wip.commit_oid,
                    wip.reference,
                ),
            ));
            lines.push(kv(
                &format!("stop-wip-scope-{}-{}", attempt.attempt_id, wip.scope.op_id),
                "Stop operation scope",
                &format!(
                    "Task {} · revision {} · generation {} · Attempt {} · operation {}",
                    wip.scope.task,
                    wip.scope.rev,
                    wip.scope.r#gen,
                    wip.scope.attempt_id,
                    wip.scope.op_id,
                ),
            ));
            lines.push(kv(
                &format!("stop-wip-scan-{}-{}", attempt.attempt_id, wip.scope.op_id),
                "Secret scan range",
                &format!(
                    "{}..{} · tree {} · command {} · environment {} · rules {}",
                    wip.scan.base,
                    wip.scan.tip,
                    wip.scan.tree,
                    wip.scan.command_digest,
                    wip.scan.environment_digest,
                    wip.scan.rules_digest,
                ),
            ));
        }
        if attempt.stop_wips_truncated {
            lines.push(KeyedView::new(
                format!("stop-wips-truncated-{}", attempt.attempt_id),
                page_ui::quiet("Earlier stop-time WIP receipts are omitted."),
            ));
        }
    }
    if history.truncated {
        lines.push(KeyedView::new(
            "attempts-truncated",
            page_ui::quiet("Earlier Attempt history is omitted."),
        ));
    }
    KeyedView::new("history", page_ui::panel(tokens::spacing::SM, lines))
}

fn task_usage_panel(usage: &eliot_core::api::TaskUsageView) -> KeyedView {
    let mut lines = vec![KeyedView::new("head", page_ui::heading("Usage by Attempt"))];
    if usage.attempts.is_empty() {
        lines.push(KeyedView::new(
            "empty",
            page_ui::quiet("No retained Attempt usage."),
        ));
    }
    for attempt in usage
        .attempts
        .iter()
        .take(eliot_core::api::MAX_USAGE_ATTEMPTS)
    {
        lines.push(kv(
            &format!("attempt-{}", attempt.attempt_id),
            "Attempt",
            &format!("{} · generation {}", attempt.attempt_id, attempt.generation),
        ));
        if let Some(wall_ms) = attempt.wall_ms {
            lines.push(kv(
                &format!("wall-{}", attempt.attempt_id),
                "Active wall time",
                &format!("{} min", wall_ms / 60_000),
            ));
        }
        if attempt.reservation_unresolved {
            lines.push(KeyedView::new(
                format!("reservation-{}", attempt.attempt_id),
                page_ui::quiet("Usage settlement is unresolved."),
            ));
        }
        if let Some(totals) = &attempt.totals {
            let scope = if totals.recent_only {
                "Recent turn costs"
            } else {
                "Retained turn costs"
            };
            let mut costs = Vec::new();
            if let Some(usd) = totals.billed_usd {
                costs.push(format!("Billed USD {usd:.8}"));
            }
            if let Some(usd) = totals.estimated_usd {
                costs.push(format!("Estimated USD {usd:.8}"));
            }
            if !totals.usd_complete {
                costs.push("Total USD unknown".into());
            }
            lines.push(kv(
                &format!("costs-{}", attempt.attempt_id),
                scope,
                &costs.join(" · "),
            ));
        }
        if attempt.turns.is_empty() {
            lines.push(KeyedView::new(
                format!("no-turns-{}", attempt.attempt_id),
                page_ui::quiet("No retained turns. Usage is unknown."),
            ));
        }
        for turn in attempt
            .turns
            .iter()
            .take(eliot_core::api::MAX_ATTEMPT_USAGE_TURNS)
        {
            lines.push(kv(
                &format!("turn-{}-{}", attempt.attempt_id, turn.turn_id),
                "Turn",
                &task_usage_turn_text(turn),
            ));
        }
        for child in &attempt.native_child_turns {
            let turn = &child.turn;
            lines.push(kv(
                &format!(
                    "native-child-{}-{}-{}",
                    attempt.attempt_id, child.child_session_id, turn.turn_id
                ),
                "Native child turn",
                &format!(
                    "session {} · parent turn {} · {}",
                    child.child_session_id,
                    child.parent_turn_id,
                    task_usage_turn_text(turn)
                ),
            ));
        }
        if attempt.turns_truncated {
            lines.push(KeyedView::new(
                format!("turns-truncated-{}", attempt.attempt_id),
                page_ui::quiet("Earlier turns for this Attempt are omitted."),
            ));
        }
        if attempt.native_child_turns_truncated {
            lines.push(KeyedView::new(
                format!("native-child-turns-truncated-{}", attempt.attempt_id),
                page_ui::quiet("Earlier native child turns for this Attempt are omitted."),
            ));
        }
    }
    if usage.truncated {
        lines.push(KeyedView::new(
            "attempts-truncated",
            page_ui::quiet("Earlier Attempts are omitted."),
        ));
    }
    KeyedView::new("usage", page_ui::panel(tokens::spacing::SM, lines))
}

fn task_usage_turn_text(turn: &eliot_core::api::UsageTurn) -> String {
    let model = turn.model.as_deref().unwrap_or("unknown model");
    let outcome = turn
        .outcome
        .map_or_else(|| "unknown".to_owned(), |outcome| format!("{outcome:?}"));
    let cost = match &turn.cost {
        eliot_core::api::UsageCost::Unknown => "unknown".to_owned(),
        eliot_core::api::UsageCost::Provider { amount, unit } => {
            format!("provider {amount} {unit}")
        }
        eliot_core::api::UsageCost::Estimate { usd } => format!("estimate ${usd:.6}"),
    };
    let tokens = format!(
        "input {} · cache read {} · cache write {} · output {} · reasoning {}",
        turn.tokens
            .input_tokens
            .map_or_else(|| "unknown".to_owned(), |value| value.to_string()),
        turn.tokens
            .cache_read_tokens
            .map_or_else(|| "unknown".to_owned(), |value| value.to_string()),
        turn.tokens
            .cache_write_tokens
            .map_or_else(|| "unknown".to_owned(), |value| value.to_string()),
        turn.tokens
            .output_tokens
            .map_or_else(|| "unknown".to_owned(), |value| value.to_string()),
        turn.tokens
            .reasoning_tokens
            .map_or_else(|| "unknown".to_owned(), |value| value.to_string()),
    );
    format!(
        "{} · {:?} · {} · {} · {} · cost {}",
        turn.turn_id, turn.state, outcome, model, tokens, cost
    )
}

fn decision_input(action: &OwnerAction) -> Option<String> {
    action
        .args
        .as_object()?
        .iter()
        .find(|(_, value)| value.is_null())
        .map(|(key, _)| key.clone())
}

fn gate_panel(gate: &TaskGateView) -> View {
    use eliot_core::api::{TaskVerdictDecision, TaskVerdictSubject};

    let status = match gate.state {
        TaskGateState::Open => "Awaiting decision",
        TaskGateState::Approved => "Approved",
        TaskGateState::Rejected => "Rejected",
        TaskGateState::Superseded => "Superseded",
    };
    let (title, evidence) = match &gate.subject {
        TaskGateSubject::Claim { route_binding } => {
            ("Executor claim Gate", gate_route_rows(route_binding))
        }
        TaskGateSubject::ReplaceExecutor {
            prior_attempt_id,
            reason,
            route_binding,
        } => {
            let mut rows = vec![
                kv("prior", "Prior Attempt", prior_attempt_id),
                kv("reason", "Reason", reason),
            ];
            rows.extend(gate_route_rows(route_binding));
            ("Executor replacement Gate", rows)
        }
        TaskGateSubject::Merge {
            step_id,
            base,
            tree,
            candidate,
            outgoing,
            registration_rev,
        } => (
            "Main publication Gate",
            vec![
                kv("step", "Step", step_id),
                kv("candidate", "Candidate", candidate),
                kv("base", "Expected base", base),
                kv("outgoing", "Outgoing commit", outgoing),
                kv("tree", "Tree", tree),
                kv(
                    "registration",
                    "Registration revision",
                    &registration_rev.to_string(),
                ),
            ],
        ),
        TaskGateSubject::Cleanup {
            step_id,
            workspace_id,
            archive_ref,
            archive_oid,
        } => (
            "Workspace cleanup Gate",
            vec![
                kv("step", "Step", step_id),
                kv("workspace", "Workspace", workspace_id),
                kv("archive", "Archive ref", archive_ref),
                kv("archive_oid", "Archived commit", archive_oid),
            ],
        ),
        TaskGateSubject::AcceptReview { result, verdict_id } => {
            let result = match result {
                TaskVerdictSubject::CodeCandidate { commit, .. } => {
                    kv("result", "Candidate", commit)
                }
                TaskVerdictSubject::Report { payload_digest, .. } => {
                    kv("result", "Report digest", payload_digest)
                }
                TaskVerdictSubject::NoChange { payload_digest, .. } => {
                    kv("result", "No-change result digest", payload_digest)
                }
                TaskVerdictSubject::Analysis { packet_digest, .. } => {
                    kv("result", "Packet digest", packet_digest)
                }
            };
            let mut rows = vec![result];
            if let Some(id) = verdict_id {
                rows.push(kv("verdict_id", "Verdict ID", id));
            }
            ("Review acceptance Gate", rows)
        }
        TaskGateSubject::AnalysisVerdict {
            subject,
            verdict_id,
            verdict,
            plan_pending_id,
            split_plan,
            ..
        } => {
            let decision = match verdict {
                TaskVerdictDecision::Accept => "Accept",
                TaskVerdictDecision::Reject => "Reject",
                TaskVerdictDecision::Continue => "Continue",
                TaskVerdictDecision::Edit => "Continue with findings",
                TaskVerdictDecision::MarkHard => "Mark as hard",
                TaskVerdictDecision::Replace => "Replace executor",
                TaskVerdictDecision::RestartClean => "Restart clean",
                TaskVerdictDecision::Split => "Split into child Tasks",
                TaskVerdictDecision::Cancel => "Cancel Task",
            };
            let mut rows = vec![
                kv("verdict", "Proposed decision", decision),
                kv("verdict_id", "Verdict ID", verdict_id),
            ];
            if let TaskVerdictSubject::Analysis { packet_digest, .. } = subject {
                rows.push(kv("packet", "Analysis packet digest", packet_digest));
            }
            if let (Some(id), Some(plan)) = (plan_pending_id, split_plan) {
                rows.push(kv("plan", "Pending plan ID", id));
                rows.push(kv(
                    "children",
                    "Proposed children",
                    &plan.0.len().to_string(),
                ));
            }
            ("Analysis verdict Gate", rows)
        }
        TaskGateSubject::Dependency {
            edit_id,
            definition_digest,
            depends,
        } => {
            let dependencies = if depends.is_empty() {
                "None".to_owned()
            } else {
                depends.join(", ")
            };
            (
                "Dependency edit Gate",
                vec![
                    kv("edit", "Edit ID", edit_id),
                    kv(
                        "definition",
                        "Proposed definition digest",
                        definition_digest,
                    ),
                    kv("dependencies", "Proposed dependencies", &dependencies),
                ],
            )
        }
    };
    let mut rows = vec![
        KeyedView::new("head", page_ui::heading(title)),
        kv("status", "State", status),
        kv("id", "Gate ID", &gate.id),
    ];
    rows.extend(evidence);
    rows.extend([
        kv(
            "workflow",
            "Workflow revision",
            &gate.workflow_rev.to_string(),
        ),
        kv("policy", "Policy revision", &gate.policy_rev.to_string()),
    ]);
    page_ui::panel(tokens::spacing::SM, rows)
}

fn gate_route_rows(route: &AcceptedRouteBinding) -> Vec<KeyedView> {
    vec![
        kv("route", "Route", &route.route_id),
        kv("harness", "Harness", &route.harness),
        kv("model", "Model", &route.model),
        kv("account", "Account", &route.account_id),
    ]
}
fn kv(key: &str, label: &str, value: &str) -> KeyedView {
    KeyedView::new(key, page_ui::kv_text(label, value))
}

fn wrapped(text: &str) -> View {
    controls::secondary(text.to_owned())
        .text_wrapping(TextWrapping::Wrap)
        .is_text_selection_enabled(true)
        .into()
}

fn stop_label(status: TaskStopStatus) -> &'static str {
    match status {
        TaskStopStatus::Planned => "Awaiting dispatch",
        TaskStopStatus::Sending => "Sent, awaiting receipt",
        TaskStopStatus::Unknown => "Outcome unknown",
        TaskStopStatus::Applied => "Applied",
        TaskStopStatus::Refused => "Refused",
        TaskStopStatus::ConfirmedAbsent => "Confirmed absent",
        TaskStopStatus::Superseded => "Superseded",
    }
}

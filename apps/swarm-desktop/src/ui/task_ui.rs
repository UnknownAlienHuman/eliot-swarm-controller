//! The committed Task detail, entered from a Project or the Owner Inbox.

use super::*;
use eliot_core::{
    AcceptedRouteBinding, AttemptRole, AttemptStatus, NativeWorkEvidence,
    api::{
        TaskGateState, TaskGateSubject, TaskGateView, TaskGetResponse, TaskStatus, TaskStopStatus,
    },
};

#[derive(Clone, Debug)]
pub(super) enum TaskMsg {
    Open(String),
    Loaded(u64, Box<Fallible<TaskGetResponse>>),
    Refresh,
}

#[derive(Default)]
pub(super) struct TaskState {
    pub(super) id: String,
    seq: u64,
    pub(super) reading: bool,
    snapshot: Option<TaskGetResponse>,
    error: Option<String>,
}

impl DesktopApp {
    pub(super) fn resnapshot_task_surfaces(&mut self, context: &ComponentContext<Self>) {
        if matches!(self.main, Main::Project | Main::Task) {
            self.resnapshot_project_tasks(context);
        }
        if self.main == Main::Task {
            self.read_task_detail(context);
        }
        if matches!(self.main, Main::Inbox | Main::Task) {
            self.read_inbox(context);
            self.read_inbox_counts(context);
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
                ..TaskState::default()
            };
        }
        if self.main != Main::Task {
            self.main = Main::Task;
            self.reprime_fields(context);
        }
        self.read_task_detail(context);
    }

    pub(super) fn read_task_detail(&mut self, context: &ComponentContext<Self>) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        self.task.seq += 1;
        self.task.reading = true;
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
            TaskMsg::Refresh => self.read_task_detail(context),
            TaskMsg::Loaded(seq, result) if seq == self.task.seq => {
                self.task.reading = false;
                match *result {
                    Ok(snapshot) => {
                        self.task.snapshot = Some(snapshot);
                        self.task.error = None;
                    }
                    Err(error) => self.task.error = Some(error),
                }
            }
            TaskMsg::Loaded(..) => {}
        }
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
                        .is_enabled(!state.reading)
                        .on_click(refresh.clone())
                        .content(controls::label("Refresh")),
                )],
            ),
        )];
        if let Some(error) = &state.error {
            items.push(KeyedView::new(
                "error",
                page_ui::read_failed(error, "Retry", !state.reading, refresh),
            ));
        }
        if let Some(snapshot) = &state.snapshot {
            items.extend(task_sections(snapshot));
        } else if state.reading {
            items.push(KeyedView::new("loading", page_ui::quiet("Reading Task…")));
        }
        page_ui::page("Task detail", tokens::page::WIDTH, items)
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
            "task_gate_budget_extend" => "Budget extension Gate".to_owned(),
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
    let budget = &detail.budget;
    let mut lines = vec![
        KeyedView::new("head", page_ui::heading("Budget")),
        kv(
            "attempts",
            "Attempts left",
            &budget.attempts_left.to_string(),
        ),
        kv(
            "wall",
            "Wall time left",
            &duration_label(budget.wall_left_ms),
        ),
        kv(
            "reserved",
            "Wall time reserved",
            &duration_label(budget.wall_reserved_ms),
        ),
        kv(
            "cost",
            "USD left",
            &budget
                .usd_left
                .map_or_else(|| "Unknown".to_owned(), |usd| format!("{usd:.2}")),
        ),
    ];
    if budget.unknown_charge {
        lines.push(KeyedView::new(
            "charge",
            page_ui::quiet("A charge is awaiting readback."),
        ));
    }
    if let Some(gate) = &budget.gate_id {
        lines.push(kv("gate", "Budget extension Gate", gate));
        lines.push(kv(
            "extension",
            "Proposed extension",
            &format!(
                "{} attempts, {} h",
                budget.extend_attempts, budget.extend_wall_hours
            ),
        ));
    }
    items.push(KeyedView::new(
        "budget",
        page_ui::panel(tokens::spacing::SM, lines),
    ));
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

fn gate_panel(gate: &TaskGateView) -> View {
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

fn duration_label(ms: i64) -> String {
    if ms >= 60_000 {
        format!("{} h {} min", ms / 3_600_000, (ms / 60_000) % 60)
    } else {
        format!("{} s", ms / 1_000)
    }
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

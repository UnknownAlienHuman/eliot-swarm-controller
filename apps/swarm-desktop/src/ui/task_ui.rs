//! The committed Task detail, entered from a Project or the Owner Inbox.

use super::*;
use eliot_core::{
    AttemptRole, AttemptStatus, NativeWorkEvidence,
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
    use eliot_core::api::{TaskVerdictDecision, TaskVerdictSubject};

    let (title, subject) = match &gate.subject {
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
        TaskGateSubject::AcceptReview { result, verdict_id } => {
            let evidence = match result {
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
            let mut subject = vec![evidence];
            if let Some(id) = verdict_id {
                subject.push(kv("verdict_id", "Verdict ID", id));
            }
            ("Review acceptance Gate", subject)
        }
        TaskGateSubject::AnalysisVerdict {
            subject: analysis,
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
            let mut subject = vec![
                kv("verdict", "Proposed decision", decision),
                kv("verdict_id", "Verdict ID", verdict_id),
            ];
            if let TaskVerdictSubject::Analysis { packet_digest, .. } = analysis {
                subject.push(kv("packet", "Analysis packet digest", packet_digest));
            }
            if let (Some(id), Some(plan)) = (plan_pending_id, split_plan) {
                subject.push(kv("plan", "Pending plan ID", id));
                subject.push(kv(
                    "children",
                    "Proposed children",
                    &plan.0.len().to_string(),
                ));
            }
            ("Analysis verdict Gate", subject)
        }
        TaskGateSubject::Dependency {
            edit_id,
            definition_digest,
            depends,
        } => {
            let task_ids = depends.join(", ");
            (
                "Dependency edit Gate",
                vec![
                    kv("edit", "Edit ID", edit_id),
                    kv(
                        "definition",
                        "Proposed definition digest",
                        definition_digest,
                    ),
                    kv(
                        "dependencies",
                        "Proposed dependencies",
                        if task_ids.is_empty() {
                            "None"
                        } else {
                            &task_ids
                        },
                    ),
                ],
            )
        }
    };
    let status = match gate.state {
        TaskGateState::Open => "Awaiting decision",
        TaskGateState::Approved => "Approved",
    };
    let mut rows = vec![
        KeyedView::new("head", page_ui::heading(title)),
        kv("status", "State", status),
        kv("id", "Gate ID", &gate.id),
    ];
    rows.extend(subject);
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

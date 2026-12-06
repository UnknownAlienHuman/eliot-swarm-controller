//! Read-only owner decision and liveness projections over existing Store rows.

use crate::context::UNDISPATCHED_SWARM_NOTE_SQL;
use eliot_core::ErrorCode;
use eliot_core::api::{
    GoalMode, GoalStatus, LaunchIntentState, LaunchIntentView, OwnerAction, OwnerInboxItem,
    OwnerInboxKind, OwnerWait, SwarmLiveness, TaskGateState, TaskGateSubject, TaskVerdictSubject,
};
use eliot_core::liveness::{self, AgentWaitEvidence, LivenessObject, Mover};
use rusqlite::{CachedStatement, Connection, OptionalExtension, ToSql};
use serde_json::{Value, json};

pub(super) trait OwnerInboxItemSink {
    fn push(&mut self, item: OwnerInboxItem);
}

impl OwnerInboxItemSink for Vec<OwnerInboxItem> {
    fn push(&mut self, item: OwnerInboxItem) {
        Vec::push(self, item);
    }
}

pub(crate) const SWITCH_FENCE_NEEDS_OWNER: &str = "switch_checkout_release_needs_owner";
pub(crate) const REPEATED_FAILURE_REASON: &str = "repeated_failure";
/// An unknown artifact fences an ended provider probe's deletion. The
/// startup recovery attempt already establishes the wait, so the inbox
/// reports it without a second liveness sample.
pub(crate) const PROBE_RECOVERY_NEEDS_OWNER: &str = "provider_probe_artifact_unknown";
pub(crate) const RESTART_CAPACITY_NEEDS_OWNER: &str = "restart_capacity_custody_unproven";
const ARTIFACT_LEDGER_SUBJECT: &str = "artifact-ledger";
const CLEANUP_WORKTREES_SUBJECT: &str = "automatic-sweep";
const ARCHIVED_UNKNOWN_COMMANDS_SUBJECT: &str = "archived-unknown-commands";
const ARCHIVED_UNKNOWN_TURNS_SUBJECT: &str = "archived-unknown-turns";
const ARCHIVED_UNKNOWN_LISTED: usize = 8;
const TASK_OWNER_WAIT_PAGE_SIZE: usize = 100;

fn queued_sends_blocked_by(
    db: &Connection,
    agent: i64,
    generation: i64,
    blocker_id: &str,
) -> eliot_core::Result<Vec<(String, String)>> {
    let mut statement = db
        .prepare_cached(
            "SELECT id FROM commands INDEXED BY commands_pending_send_page
         WHERE target = ?1 AND generation = ?2 AND verb = 'send'
           AND state IN ('accepted','queued')
         ORDER BY created_at, id LIMIT 64",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([agent, generation], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    let sends = rows
        .map(|row| row.map(|send_id| (send_id, "send".to_owned())))
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    // No queued SEND can display a blocker on an empty page. Resolve the
    // full outcome gate only when the generation has input to annotate.
    if sends.is_empty()
        || !crate::send_outcome_gate_blockers(db, agent, generation, None)?
            .iter()
            .any(|blocker| {
                blocker.kind == "command" && blocker.id == blocker_id && blocker.state == "unknown"
            })
    {
        return Ok(Vec::new());
    }
    Ok(sends)
}

fn artifact_capacity_item(connection: &Connection) -> eliot_core::Result<Option<OwnerInboxItem>> {
    let capacity = super::cleanup::artifact_capacity(connection)?;
    if !capacity.approaching_limit() {
        return Ok(None);
    }
    let at_limit = capacity.active >= capacity.limit;
    let reason = if at_limit {
        "artifact_registration_limit"
    } else {
        "artifact_capacity_near_limit"
    };
    Ok(Some(OwnerInboxItem {
        kind: OwnerInboxKind::ArtifactCapacity,
        subject: ARTIFACT_LEDGER_SUBJECT.to_owned(),
        revision: reason.to_owned(),
        age_ms: 0,
        reason: reason.to_owned(),
        detail: Some(format!(
            "{} of {} active artifact registration slots are in use. Managed launches can still record custody.",
            capacity.active, capacity.limit,
        )),
        recommended: None,
        choices: Vec::new(),
        instructions: Some(
            "Review safe candidates with swarm cleanup plan --scope all.".to_owned(),
        ),
        envelope: None,
        wait: None,
        group: None,
        blocks_work: false,
        outcome_unknown: false,
        audit_history: None,
    }))
}

fn cleanup_worktrees_item(
    connection: &Connection,
    now: i64,
) -> eliot_core::Result<Option<OwnerInboxItem>> {
    use std::fmt::Write;
    let Some((seq, finished_at, mut data)) =
        super::cleanup::latest_cleanup_sweep_decisions(connection)?
    else {
        return Ok(None);
    };
    let total = data["total"].as_u64().unwrap_or_default();
    if total == 0 {
        return Ok(None);
    }
    let worktrees: Vec<(String, i64, String)> = serde_json::from_value(data["worktrees"].take())
        .map_err(|_| {
            eliot_core::Error::new(
                ErrorCode::SourceIntegrity,
                "invalid cleanup sweep decisions",
            )
        })?;
    let mut instructions = String::from(
        "Commit or stash tracked edits, preserve untracked files, or merge unmerged work. The next sweep checks again. To remove a clean worktree now while retaining its branch:\n",
    );
    for (agent, generation, reason) in &worktrees {
        let _ = writeln!(
            instructions,
            "{agent} generation {generation} ({reason})\n  swarm worktree remove {agent} --generation {generation}"
        );
    }
    if total > worktrees.len() as u64 {
        let _ = writeln!(
            instructions,
            "{} more worktrees. Browse cleanup inventory with swarm cleanup plan --scope all.",
            total - worktrees.len() as u64
        );
    }
    let mut pending = item(
        OwnerInboxKind::CleanupWorktrees,
        CLEANUP_WORKTREES_SUBJECT.to_owned(),
        seq.to_string(),
        now,
        finished_at,
        "worktrees_awaiting_owner_decision",
        None,
        Vec::new(),
    );
    pending.detail = Some(format!("{total} worktrees await an Owner decision."));
    pending.instructions = Some(instructions);
    Ok(Some(pending))
}

pub(crate) fn project(
    connection: &Connection,
    now: i64,
) -> eliot_core::Result<(Vec<OwnerInboxItem>, SwarmLiveness)> {
    let mut items = Vec::new();
    let liveness = project_into(connection, now, &mut items)?;

    items.sort_by(|left, right| {
        left.kind
            .cmp(&right.kind)
            .then_with(|| left.subject.cmp(&right.subject))
    });
    Ok((items, liveness))
}

pub(super) fn project_into(
    connection: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
) -> eliot_core::Result<SwarmLiveness> {
    let mut liveness = SwarmLiveness::default();

    project_requests(connection, now, items, &mut liveness, &[])?;
    project_unknown_commands(connection, now, items, &mut liveness, &[])?;
    project_unknown_restores(connection, now, items, &mut liveness, &[])?;
    project_unknown_turns(connection, now, items, &mut liveness, &[])?;
    project_restart_capacity(connection, now, items, &mut liveness, &[])?;
    project_holds(connection, now, items, &mut liveness, &[])?;
    project_harness_checks(connection, now, items, &mut liveness, &[])?;
    project_harness_auth(connection, now, items, &mut liveness, &[])?;
    project_agents(connection, now, items, &mut liveness, &[])?;
    project_resume_failures(connection, now, items, &mut liveness, &[])?;
    project_goals(connection, now, items, &mut liveness, &[])?;
    project_launch_intents(connection, now, items, &mut liveness, &[])?;
    project_task_owner_waits(connection, now, items, None)?;
    project_trigger_waits(connection, now, items, &mut liveness, &[])?;
    project_task_scoped_waits(connection, now, items, None, None)?;
    project_supervisor_waits(connection, now, items, None)?;
    project_assignment_waits(connection, now, items, &mut liveness, &[])?;
    project_folder_timer_waits(connection, now, items, None)?;
    project_timers(connection, now, items, &mut liveness, &[])?;
    project_handoffs(connection, now, items, &mut liveness, &[])?;
    project_cyber_policy_refusals(connection, now, items, &mut liveness, &[])?;
    project_switch_fences(connection, now, items, &mut liveness, &[])?;
    project_work_not_in_git(connection, now, items, &mut liveness, &[])?;
    project_probe_recovery_artifacts(connection, now, items, &mut liveness, &[])?;
    project_repeated_failures(connection, now, items, None)?;
    if let Some(item) = artifact_capacity_item(connection)? {
        items.push(item);
    }
    if let Some(item) = cleanup_worktrees_item(connection, now)? {
        items.push(item);
    }
    project_unknown_project_checks(connection, now, items, &mut liveness, &[])?;

    Ok(liveness)
}

/// Reuse the projection for an exact subject, with equality predicates on
/// the source row's indexed keys before reading events or deriving actions.
pub(crate) fn project_item(
    db: &Connection,
    kind: OwnerInboxKind,
    subject: &str,
    now: i64,
) -> eliot_core::Result<Option<OwnerInboxItem>> {
    if kind == OwnerInboxKind::Stuck
        && let Some(cause) = subject.strip_prefix("repeat:")
    {
        let mut items = Vec::new();
        project_repeated_failures(db, now, &mut items, Some(cause))?;
        return Ok(items.pop());
    }
    if kind == OwnerInboxKind::Stuck
        && (subject.starts_with("runtime-journal:")
            || subject.starts_with("runtime-adoption:")
            || subject.starts_with("handoff:agent:")
            || subject.starts_with("disk-reserve:")
            || super::coordination::is_daemon_incident_subject(subject)
            || subject.starts_with("update-stop:"))
    {
        let mut items = Vec::new();
        project_supervisor_waits(db, now, &mut items, Some(subject))?;
        return Ok(items.pop());
    }
    if kind == OwnerInboxKind::LaunchQueue
        && let Some(rule) = subject.strip_prefix("folder_timer:")
    {
        let mut items = Vec::new();
        project_folder_timer_waits(db, now, &mut items, Some(rule))?;
        return Ok(items.pop());
    }
    if kind == OwnerInboxKind::UnknownCommand && subject == ARCHIVED_UNKNOWN_COMMANDS_SUBJECT {
        let mut items = Vec::new();
        let mut stats = SwarmLiveness::default();
        project_unknown_commands(db, now, &mut items, &mut stats, &[])?;
        return Ok(items.into_iter().find(|item| item.subject == subject));
    }
    if kind == OwnerInboxKind::UnknownTurn && subject == ARCHIVED_UNKNOWN_TURNS_SUBJECT {
        let mut items = Vec::new();
        let mut stats = SwarmLiveness::default();
        project_unknown_turns(db, now, &mut items, &mut stats, &[])?;
        return Ok(items.into_iter().find(|item| item.subject == subject));
    }
    if kind == OwnerInboxKind::TaskWait {
        if let Some(task) = subject.strip_prefix("task-control:") {
            return project_task_controls(db, now, task);
        }
        let mut items = Vec::new();
        if let Some(task) = subject.strip_prefix("task:") {
            project_task_owner_waits(db, now, &mut items, Some(task))?;
        } else {
            project_task_scoped_waits(db, now, &mut items, Some(subject), None)?;
        }
        return Ok(items.pop().filter(|item| item.subject == subject));
    }
    type Projector = fn(
        &Connection,
        i64,
        &mut dyn OwnerInboxItemSink,
        &mut SwarmLiveness,
        &[&dyn ToSql],
    ) -> eliot_core::Result<()>;
    let (projector, key): (Projector, &str) = match kind {
        OwnerInboxKind::TaskWait => return Ok(None),
        OwnerInboxKind::TriggerWait => (project_trigger_waits, subject),
        OwnerInboxKind::ArtifactCapacity => {
            return if subject == ARTIFACT_LEDGER_SUBJECT {
                artifact_capacity_item(db)
            } else {
                Ok(None)
            };
        }
        OwnerInboxKind::CleanupWorktrees => {
            return if subject == CLEANUP_WORKTREES_SUBJECT {
                cleanup_worktrees_item(db, now)
            } else {
                Ok(None)
            };
        }
        OwnerInboxKind::ProjectCheck => (project_unknown_project_checks, subject),
        OwnerInboxKind::HarnessRequest => (project_requests, subject),
        OwnerInboxKind::UnknownCommand => match subject.strip_prefix("checkpoint_restore:") {
            Some(id) => (project_unknown_restores, id),
            None => (project_unknown_commands, subject),
        },
        OwnerInboxKind::UnknownTurn => (project_unknown_turns, subject),
        OwnerInboxKind::Hold => (project_holds, subject),
        OwnerInboxKind::HarnessCheck => (project_harness_checks, subject),
        OwnerInboxKind::HarnessAuth => (project_harness_auth, subject),
        OwnerInboxKind::Agent => (project_resume_failures, subject),
        OwnerInboxKind::BlockedGoal => (project_goals, subject),
        OwnerInboxKind::Handoff if subject.starts_with("refusal:") => {
            let Some((_, seq)) = subject.rsplit_once(':') else {
                return Ok(None);
            };
            (project_cyber_policy_refusals, seq)
        }
        OwnerInboxKind::Handoff => (project_handoffs, subject),
        OwnerInboxKind::WorkNotInGit => (project_work_not_in_git, subject),
        OwnerInboxKind::LaunchQueue | OwnerInboxKind::Stuck => match subject.split_once(':') {
            Some(("command", id)) if kind == OwnerInboxKind::Stuck => {
                (project_unknown_commands, id)
            }
            Some(("switch", id)) if kind == OwnerInboxKind::Stuck => (project_switch_fences, id),
            Some(("hold", scope)) if kind == OwnerInboxKind::Stuck => (project_holds, scope),
            Some(("goal", goal)) if kind == OwnerInboxKind::Stuck => (project_goals, goal),
            Some(("timer", timer)) if kind == OwnerInboxKind::Stuck => (project_timers, timer),
            Some(("artifact", id)) if kind == OwnerInboxKind::Stuck => {
                (project_probe_recovery_artifacts, id)
            }
            Some(("restart-capacity", key)) if kind == OwnerInboxKind::Stuck => {
                (project_restart_capacity, key)
            }
            Some(("launch", id)) => (project_launch_intents, id),
            Some(("assignment", timer)) => (project_assignment_waits, timer),
            Some((agent, generation))
                if kind == OwnerInboxKind::Stuck
                    && generation.starts_with('g')
                    && eliot_core::parse_agent_id(agent).is_ok() =>
            {
                (project_agents, agent)
            }
            _ => return Ok(None),
        },
    };
    let mut items = Vec::new();
    let mut stats = SwarmLiveness::default();
    // Agent and Goal keys are numeric in Store, and requests/turns have
    // composite keys with a generation and an arbitrary native ID.
    let key_kind = if kind == OwnerInboxKind::Stuck {
        subject
            .split_once(':')
            .map_or(subject, |(prefix, _)| prefix)
    } else {
        kind.as_str()
    };
    match key_kind {
        "restart-capacity" => {
            let Some((agent, generation)) = key.split_once(":g") else {
                return Ok(None);
            };
            let (Ok(agent), Ok(generation)) =
                (eliot_core::parse_agent_id(agent), generation.parse::<i64>())
            else {
                return Ok(None);
            };
            projector(db, now, &mut items, &mut stats, &[&agent, &generation])?;
        }
        "harness_request" | "unknown_turn" => {
            let Some((agent, tail)) = key.split_once(":g") else {
                return Ok(None);
            };
            let Some((generation, native_id)) = tail.split_once(':') else {
                return Ok(None);
            };
            let (Ok(agent), Ok(generation)) =
                (eliot_core::parse_agent_id(agent), generation.parse::<i64>())
            else {
                return Ok(None);
            };
            projector(
                db,
                now,
                &mut items,
                &mut stats,
                &[&agent, &generation, &native_id],
            )?;
        }
        "work_not_in_git" => {
            let mut parts = key.splitn(3, ':');
            let (Some(agent), Some(generation)) = (parts.next(), parts.next()) else {
                return Ok(None);
            };
            let (Ok(agent), Some(Ok(generation))) = (
                eliot_core::parse_agent_id(agent),
                generation.strip_prefix('g').map(str::parse::<i64>),
            ) else {
                return Ok(None);
            };
            projector(db, now, &mut items, &mut stats, &[&agent, &generation])?;
        }
        "project_check" => {
            let Some(seq) = key
                .strip_prefix('c')
                .and_then(|value| value.parse::<i64>().ok())
            else {
                return Ok(None);
            };
            projector(db, now, &mut items, &mut stats, &[&seq])?;
        }
        "blocked_goal" | "goal" => {
            let Some((agent, mode)) = key.split_once(':') else {
                return Ok(None);
            };
            let Ok(agent) = eliot_core::parse_agent_id(agent) else {
                return Ok(None);
            };
            projector(db, now, &mut items, &mut stats, &[&agent, &mode])?;
        }
        "timer" => {
            let principal_len = if let Some(rest) = key.strip_prefix("project:") {
                rest.find(':').map(|len| len + "project:".len())
            } else {
                key.find(':')
            };
            let Some(index) = principal_len else {
                return Ok(None);
            };
            let (principal, rule) = key.split_at(index);
            let rule = &rule[1..];
            projector(db, now, &mut items, &mut stats, &[&principal, &rule])?;
        }
        "agent" => {
            let Ok(agent) = eliot_core::parse_agent_id(key) else {
                return Ok(None);
            };
            projector(db, now, &mut items, &mut stats, &[&agent])?;
        }
        agent if kind == OwnerInboxKind::Stuck && eliot_core::parse_agent_id(agent).is_ok() => {
            let agent = eliot_core::parse_agent_id(agent)?;
            projector(db, now, &mut items, &mut stats, &[&agent])?;
        }
        _ => projector(db, now, &mut items, &mut stats, &[&key])?,
    }
    Ok(items
        .into_iter()
        .find(|item| item.kind == kind && item.subject == subject))
}

impl crate::Store {
    pub fn task_decisions(
        &self,
        task_id: &str,
        now: i64,
    ) -> eliot_core::Result<Vec<eliot_core::api::TaskDecisionGroup>> {
        self.ensure_committed_reads()?;
        let mut items = Vec::new();
        items.extend(project_task_controls(&self.connection, now, task_id)?);
        project_task_owner_waits(&self.connection, now, &mut items, Some(task_id))?;
        project_task_scoped_waits(&self.connection, now, &mut items, None, Some(task_id))?;
        Ok(items
            .into_iter()
            .filter_map(|item| {
                let key = eliot_core::api::OwnerInboxItemRef {
                    kind: item.kind,
                    subject: item.subject,
                    revision: item.revision,
                };
                let choices: Vec<_> = item
                    .choices
                    .into_iter()
                    .filter(|action| {
                        action.method.starts_with("task.")
                            && !eliot_core::api::discovery::is_read_only(&action.method)
                    })
                    .collect();
                (!choices.is_empty()).then_some(eliot_core::api::TaskDecisionGroup {
                    item: key,
                    choices,
                    detail: item.detail,
                })
            })
            .collect())
    }

    pub fn task_current_wait(
        &self,
        task_id: &str,
        now: i64,
    ) -> eliot_core::Result<Option<OwnerWait>> {
        self.ensure_committed_reads()?;
        let item = project_item(
            &self.connection,
            OwnerInboxKind::TaskWait,
            &format!("task:{task_id}"),
            now,
        )?;
        Ok(item.and_then(|item| {
            item.wait
                .or_else(|| item.envelope.map(|envelope| envelope.wait))
        }))
    }
}

fn project_task_controls(
    db: &Connection,
    now: i64,
    task_id: &str,
) -> eliot_core::Result<Option<OwnerInboxItem>> {
    use super::tasks::{
        task_has_open_integration_tx, task_pending_edit_id_tx, task_pending_kind_tx,
    };
    use eliot_core::api::TaskStatus;
    let task = match super::tasks::task_summary(db, task_id) {
        Ok(task) => task,
        Err(error) if error.code == ErrorCode::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if matches!(task.status, TaskStatus::Done | TaskStatus::Cancelled) {
        return Ok(None);
    }
    let args = json!({"task_id": task_id, "expected_rev": task.rev});
    let mut choices = Vec::new();
    let paused = task.held_reason.as_deref() == Some("blocked:owner_stop");
    let auth_required = task.held_reason.as_deref() == Some("auth_required");
    let pause_pending = task_pending_kind_tx(db, task_id, "owner_stop")?;
    if auth_required {
        let harness: Option<String> = db
            .query_row(
                "SELECT json_extract(a.route_binding_json,'$.harness')
                 FROM tasks t JOIN task_attempts a
                   ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
                 WHERE t.id=?1",
                [task_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map_err(sql_error!())?
            .flatten();
        if let Some(harness) = harness {
            choices.push(action(
                "sign_in_provider",
                "auth.login",
                json!({"harness":harness,"revision":null}),
            ));
        }
        if !super::tasks::task_infra_custody_open_on(db, task_id)? {
            choices.push(action("resume_task", "task.resume", args.clone()));
        }
    } else if paused || pause_pending {
        if !paused || !super::tasks::task_infra_custody_open_on(db, task_id)? {
            choices.push(action("resume_task", "task.resume", args.clone()));
        }
    } else {
        let mut pause = args.clone();
        pause["reason"] = json!("Owner paused the Task in Fluent.");
        choices.push(action("pause_task", "task.stop", pause));
    }
    if !task_pending_kind_tx(db, task_id, "cancel")? {
        let mut cancel = args.clone();
        cancel["reason"] = Value::Null;
        choices.push(action("cancel_task", "task.cancel", cancel));
    }
    let integration_held: bool = db.query_row(
        "SELECT COALESCE(held_reason GLOB 'integration_*',0)
             OR (COALESCE(held_reason,'')='blocked:owner_stop' AND COALESCE(held_reason_before GLOB 'integration_*',0))
         FROM tasks WHERE id=?1", [task_id], |row| row.get(0),
    ).map_err(sql_error!())?;
    let edit_now = matches!(
        task.status,
        TaskStatus::Ready | TaskStatus::Claimed | TaskStatus::Running | TaskStatus::Held
    ) && !integration_held;
    if (edit_now || task_has_open_integration_tx(db, task_id)?)
        && task_pending_edit_id_tx(db, task_id)?.is_none()
    {
        let mut edit = args;
        edit["goal"] = Value::Null;
        choices.push(action("edit_task_goal", "task.edit", edit));
    }
    Ok(Some(item(
        OwnerInboxKind::TaskWait,
        format!("task-control:{task_id}"),
        format!("{}:{:?}", task.rev, task.status),
        now,
        now,
        "task_controls",
        None,
        choices,
    )))
}

fn project_task_scoped_waits(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    exact: Option<&str>,
    task_id: Option<&str>,
) -> eliot_core::Result<()> {
    let mut statement = db
        .prepare_cached(
            "SELECT m.thread,m.delivery_id,m.admitted_at,
                    COALESCE(c.task_id,r.task_id,s.task_id,a.task_id,t.id),
                    m.thread GLOB 'task-custody:*' OR COALESCE(s.state='unknown',0),
                    EXISTS (
             SELECT 1 FROM integration_steps s WHERE s.task_id=c.task_id AND s.gen=c.gen
               AND s.kind='cleanup' AND s.state='unknown'
               AND json_extract(s.input,'$.scope.attempt_id')=c.attempt_id)
         FROM messages m
         LEFT JOIN task_attempt_custody c
           ON (m.thread GLOB 'task-cleanup:*' OR m.thread GLOB 'task-custody:*')
           AND c.attempt_id=substr(m.thread,length('task-custody:')+1)
         LEFT JOIN check_runs r ON m.thread GLOB 'task-check:*'
           AND r.id=substr(m.thread,length('task-check:')+1)
         LEFT JOIN task_detector_steers s ON m.thread GLOB 'task-steer:*'
           AND s.op_id=substr(m.thread,length('task-steer:')+1)
           AND s.state IN ('planned','refused','unknown')
         LEFT JOIN task_analysis_subjects a ON m.thread GLOB 'task-analysis-route:*'
           AND a.packet_digest=substr(m.thread,length('task-analysis-route:')+1)
           AND a.closed_at IS NULL
         LEFT JOIN tasks t ON (
           m.thread='task-review-route:' || t.id AND t.status='review'
           OR m.thread='task-dependency:' || t.id AND t.pending_edit_id IS NOT NULL
         )
         WHERE m.recipient=0 AND m.owner_wait_closed_at IS NULL
           AND (?1 IS NULL OR m.thread=?1)
           AND COALESCE(c.task_id,r.task_id,s.task_id,a.task_id,t.id) IS NOT NULL
           AND (?2 IS NULL OR COALESCE(c.task_id,r.task_id,s.task_id,a.task_id,t.id)=?2)
         LIMIT CASE WHEN ?2 IS NULL THEN -1 ELSE 32 END",
        )
        .map_err(sql_error!())?;
    let mut rows = statement.query([exact, task_id]).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let subject: String = row.get(0).map_err(sql_error!())?;
        let delivery: String = row.get(1).map_err(sql_error!())?;
        let changed_at: i64 = row.get(2).map_err(sql_error!())?;
        let task: String = row.get(3).map_err(sql_error!())?;
        let custody_unknown: bool = row.get(4).map_err(sql_error!())?;
        let envelope = super::coordination::owner_wait_envelope_on(db, delivery.clone())?;
        let check_custody = envelope.wait.reason == "check_custody_unproven";
        let mut choices = vec![action("inspect", "task.get", json!({"task_id":task}))];
        let mut binding = delivery;
        let mut detail = None;
        if envelope.wait.reason == "task_cleanup_gate"
            && let Some(workspace) = subject.strip_prefix("task-cleanup:")
            && let Some(gate) =
                super::task_integration::task_cleanup_gate_on(db, &task, Some(workspace))?
            && gate.state == TaskGateState::Open
            && let TaskGateSubject::Cleanup {
                archive_ref,
                archive_oid,
                ..
            } = &gate.subject
        {
            binding = json!([binding, gate.id]).to_string();
            detail = Some(format!(
                "Workspace {workspace}\nArchive {archive_ref} at {archive_oid}"
            ));
            choices[0] = action(
                "inspect",
                "task.gate.get",
                json!({"task_id":task,"workspace_id":workspace}),
            );
            let mut args = json!({"task_id":task,"expected_rev":gate.rev,"gate_id":gate.id});
            choices.push(action("approve_removal", "task.gate.decide", args.clone()));
            args["reject"] = json!("Keep the archived Workspace.");
            choices.push(action("keep_workspace", "task.gate.decide", args));
        }
        if envelope.wait.reason == "gate:dependency"
            && let Some(gate) = super::tasks::dependency_task_gate_on(db, &task)?
        {
            choices.push(approve_task_gate(&gate));
        }
        let mut entry = item(
            OwnerInboxKind::TaskWait,
            subject,
            binding,
            now,
            changed_at,
            &envelope.wait.reason,
            None,
            choices,
        );
        entry.detail = detail;
        entry.envelope = Some(envelope);
        entry.blocks_work = custody_unknown || check_custody;
        entry.outcome_unknown = entry.blocks_work || row.get(5).map_err(sql_error!())?;
        items.push(entry);
    }
    Ok(())
}

fn project_supervisor_waits(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    exact: Option<&str>,
) -> eliot_core::Result<()> {
    let mut statement = db
        .prepare_cached(
            "SELECT thread,delivery_id,admitted_at,text FROM messages
         WHERE recipient=0 AND owner_wait_closed_at IS NULL
           AND (thread GLOB 'runtime-journal:*' OR thread GLOB 'runtime-adoption:*'
                OR thread GLOB 'handoff:agent:*'
                OR thread GLOB 'update-stop:*' OR thread GLOB 'daemon-restart:*'
                OR thread GLOB 'daemon-panic:*' OR thread GLOB 'disk-reserve:*'
                OR thread GLOB 'store-writer:*')
           AND (?1 IS NULL OR thread=?1)",
        )
        .map_err(sql_error!())?;
    let mut rows = statement.query([exact]).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let subject: String = row.get(0).map_err(sql_error!())?;
        let delivery: String = row.get(1).map_err(sql_error!())?;
        let admitted = row.get(2).map_err(sql_error!())?;
        let raw: String = row.get(3).map_err(sql_error!())?;
        let wait: OwnerWait = serde_json::from_str(&raw).map_err(|_| {
            crate::Error::new(ErrorCode::Corrupt, "Supervisor wait Envelope is invalid")
        })?;
        let (informational, actions) = match subject.split(':').collect::<Vec<_>>().as_slice() {
            ["handoff", "agent", agent_id, generation] => {
                let generation = generation.parse::<i64>().map_err(|_| {
                    crate::Error::new(ErrorCode::Corrupt, "Handoff wait generation is invalid")
                })?;
                let agent = crate::parse_agent_id(agent_id)?;
                if crate::load_agent_by_num(db, agent)?
                    .is_none_or(|agent| agent.generation != generation || agent.archived)
                {
                    continue;
                }
                (
                    false,
                    vec![
                        action("inspect", "agent.get", json!({"id": agent_id})),
                        action(
                            "resume",
                            "command.submit",
                            json!({"verb": "resume", "target": agent_id,
                                   "expected_generation": generation, "args": {}}),
                        ),
                    ],
                )
            }
            ["runtime-adoption", "agent", agent_id, generation] => {
                let agent_num = crate::parse_agent_id(agent_id)?;
                let generation = generation.parse::<i64>().map_err(|_| {
                    crate::Error::new(ErrorCode::Corrupt, "Runtime adoption generation is invalid")
                })?;
                let retained_capacity = db
                    .query_row(
                        &format!(
                            "SELECT EXISTS(SELECT 1 FROM agents a WHERE a.id=?1 AND a.generation=?2 AND {})",
                            super::capacity::RESTART_RETAINED_RESERVATION,
                        ),
                        rusqlite::params![agent_num, generation],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(sql_error!())?;
                if retained_capacity {
                    // The retained-capacity projection is immediately reportable
                    // and carries the adoption evidence as detail. Keep one
                    // blocking Inbox row for this Agent generation.
                    continue;
                }
                (
                    false,
                    vec![action("inspect", "agent.get", json!({"id": agent_id}))],
                )
            }
            [_, "agent", agent_id, _] => (
                false,
                vec![action("inspect", "agent.get", json!({"id": agent_id}))],
            ),
            [_, "task", task_id, _, _] => (
                false,
                vec![action("inspect", "task.get", json!({"task_id": task_id}))],
            ),
            [_, "retention", name] if !name.is_empty() => (true, Vec::new()),
            ["daemon-restart" | "daemon-panic" | "store-writer", id]
                if ulid::Ulid::from_string(id).is_ok() =>
            {
                (true, Vec::new())
            }
            ["disk-reserve", volume] if volume.parse::<u64>().is_ok() => (false, Vec::new()),
            ["update-stop", id] if !id.is_empty() => {
                let restored = db
                    .query_row(
                        "SELECT EXISTS(
                           SELECT 1 FROM commands stopped
                           JOIN agents a ON a.id=stopped.target
                           JOIN commands resumed ON resumed.target=stopped.target
                           WHERE stopped.id=?1 AND stopped.verb='stop'
                             AND stopped.generation IS NOT NULL
                             AND resumed.verb='resume' AND resumed.state='applied'
                             AND resumed.generation>stopped.generation
                             AND a.generation>=resumed.generation
                         )",
                        [id],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(sql_error!())?;
                if restored {
                    continue;
                }
                (
                    false,
                    vec![action("inspect", "command.get", json!({"id": id}))],
                )
            }
            _ => {
                return Err(crate::Error::new(
                    ErrorCode::Corrupt,
                    "Supervisor wait scope is invalid",
                ));
            }
        };
        let mut entry = item(
            OwnerInboxKind::Stuck,
            subject,
            delivery.clone(),
            now,
            admitted,
            &wait.reason,
            None,
            actions,
        );
        apply_owner_wait(db, &mut entry, Some(delivery), wait)?;
        entry.blocks_work = !informational;
        items.push(entry);
    }
    Ok(())
}

fn apply_owner_wait(
    db: &Connection,
    item: &mut OwnerInboxItem,
    delivery: Option<String>,
    wait: OwnerWait,
) -> eliot_core::Result<()> {
    item.envelope = delivery
        .map(|id| super::coordination::owner_wait_envelope_on(db, id))
        .transpose()?;
    if item
        .envelope
        .as_ref()
        .is_none_or(|envelope| envelope.wait != wait)
    {
        item.wait = Some(wait);
    }
    item.blocks_work = true;
    Ok(())
}

pub(super) const PROJECT_CHECK_MARK_REVIEWED: &str = "mark_reviewed";

fn project_unknown_project_checks(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    _stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut statement = projection_query(
        db,
        "SELECT completion_seq, agent, generation, turn_id, fingerprint, settled_at
         FROM project_check_obligations WHERE state='settled' AND outcome='unknown'",
        "completion_seq=?1",
        bindings,
    )?;
    let rows = statement
        .query_map(bindings, |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<i64>>(5)?.unwrap_or_default(),
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (seq, agent, generation, turn, fingerprint, settled_at) = row.map_err(sql_error!())?;
        let mut projected = item(
            OwnerInboxKind::ProjectCheck,
            format!("c{seq}"),
            format!("unknown:{settled_at}"),
            now,
            settled_at,
            "project_check_outcome_unknown",
            None,
            vec![
                action("inspect", "agent.get", json!({"id":format!("a{agent}")})),
                action(PROJECT_CHECK_MARK_REVIEWED, "owner.decide", json!({})),
            ],
        );
        projected.outcome_unknown = true;
        projected.detail = Some(format!(
            "Check for turn {turn} on Agent a{agent} generation {generation} ended without verified completion. Its captured worktree was {fingerprint}. Review event {seq} and any retained evidence, then choose Mark reviewed to remove this Inbox item. The check receipt remains unknown and the original check will not be replayed."
        ));
        items.push(projected);
    }
    Ok(())
}

fn project_repeated_failures(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    cause: Option<&str>,
) -> eliot_core::Result<()> {
    let sql = "SELECT r.cause, r.occurrence, r.opened_at, r.message
         FROM repeat_failure_alerts r LEFT JOIN agents a ON a.id = r.goal_agent
         WHERE r.expires_at > ?1 AND (r.goal_agent IS NULL OR
           (a.generation = r.goal_generation AND a.state NOT IN ('stopped','failed','lost')))";
    let (mut stmt, bindings): (_, &[&dyn ToSql]) = if let Some(cause) = &cause {
        (
            db.prepare_cached(&format!("{sql} AND r.cause = ?2"))
                .map_err(sql_error!())?,
            &[&now, cause],
        )
    } else {
        (db.prepare_cached(sql).map_err(sql_error!())?, &[&now])
    };
    let rows = stmt
        .query_map(bindings, |row| {
            let mut alert = item(
                OwnerInboxKind::Stuck,
                format!("repeat:{}", row.get::<_, String>(0)?),
                row.get(1)?,
                now,
                row.get(2)?,
                REPEATED_FAILURE_REASON,
                None,
                Vec::new(),
            );
            alert.detail = Some(row.get(3)?);
            Ok(alert)
        })
        .map_err(sql_error!())?;
    for row in rows {
        items.push(row.map_err(sql_error!())?);
    }
    Ok(())
}

fn projection_query<'a>(
    db: &'a Connection,
    sql: &str,
    predicate: &str,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<CachedStatement<'a>> {
    if bindings.is_empty() {
        db.prepare_cached(sql)
    } else {
        db.prepare_cached(&format!("{sql} AND {predicate}"))
    }
    .map_err(sql_error!())
}

fn project_requests(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(db,
        "SELECT r.agent,r.generation,r.request_id,r.turn_id,r.kind,r.details,
                COALESCE((SELECT MIN(e.ts) FROM events e WHERE e.agent=r.agent
                  AND e.generation=r.generation AND e.kind='request.opened'
                  AND e.kind IN ('request.opened','request.resolved','request.closed')
                  AND json_extract(e.data,'$.request_id')=r.request_id),a.updated_at),
                COALESCE((SELECT MAX(e.seq) FROM events e WHERE e.agent=r.agent
                  AND e.generation=r.generation AND e.kind IN ('request.opened','request.resolved','request.closed')
                  AND json_extract(e.data,'$.request_id')=r.request_id),0)
         -- The request table stays outside: scanning every visible Agent
         -- to find no open request costs the whole fleet on each read.
         FROM pending_requests r CROSS JOIN agents a ON a.id=r.agent AND a.generation=r.generation
         WHERE r.state='pending' AND a.archived=0
           AND a.state NOT IN ('stopped','failed','lost')
           AND json_type(a.profile_snapshot, '$._harness_check') IS NULL
           AND NOT EXISTS (SELECT 1 FROM agent_successors s
             WHERE s.agent=r.agent AND s.generation=r.generation)", "r.agent=?1 AND r.generation=?2 AND r.request_id=?3", bindings)?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, i64>(7)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (agent, generation, request, turn, kind, raw_details, since, event_seq) =
            row.map_err(sql_error!())?;
        let details: Value = serde_json::from_str(&raw_details).map_err(|e| {
            crate::Error::new(ErrorCode::Corrupt, format!("invalid request details: {e}"))
        })?;
        let subject = format!("a{agent}:g{generation}:{request}");
        let result = liveness::mover(&LivenessObject::HarnessRequest { since }, now);
        tally(stats, &result);
        let choices = request_choices(agent, generation, &request, &turn, &kind, &details);
        let mut projected = item(
            OwnerInboxKind::HarnessRequest,
            subject,
            format!("event:{event_seq}"),
            now,
            since,
            "harness_request_needs_owner_reply",
            None,
            choices,
        );
        if matches!(kind.as_str(), "approval" | "permission") {
            projected.detail = offered_scopes_detail(&details);
        }
        items.push(projected);
    }
    Ok(())
}

/// Owner-facing offered choices with scopes for an approval request, so a
/// bare-verb refusal ("name choice_id") is actionable: the owner sees each
/// choice id with its scope. Bounded to a short list with truncated fields.
fn offered_scopes_detail(details: &Value) -> Option<String> {
    const LISTED: usize = 8;
    let choices = details.get("choices")?.as_array()?;
    if choices.is_empty() {
        return None;
    }
    let mut parts = Vec::new();
    for choice in choices.iter().take(LISTED) {
        let decision = choice
            .get("decision")
            .and_then(Value::as_str)
            .unwrap_or("?");
        let label = choice.get("label").and_then(Value::as_str).unwrap_or("?");
        let id = choice.get("id").and_then(Value::as_str).unwrap_or("?");
        let scope = choice
            .get("scope")
            .and_then(Value::as_str)
            .unwrap_or("unspecified");
        parts.push(format!(
            "{} {} [{}] ({})",
            truncate_chars(decision, 12),
            truncate_chars(label, 60),
            truncate_chars(id, 64),
            truncate_chars(scope, 16)
        ));
    }
    let mut detail = format!("Offered: {}", parts.join("; "));
    if choices.len() > LISTED {
        detail.push_str(&format!("; and {} more", choices.len() - LISTED));
    }
    Some(detail)
}

fn truncate_chars(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

fn request_choices(
    agent: i64,
    generation: i64,
    request: &str,
    turn: &str,
    kind: &str,
    details: &Value,
) -> Vec<OwnerAction> {
    let verbs: &[&str] = match kind {
        "permission" | "approval" => &["approve", "deny"],
        "question" => {
            let secret = details
                .get("questions")
                .and_then(Value::as_array)
                .is_some_and(|questions| {
                    questions.iter().any(|question| {
                        question.get("is_secret").and_then(Value::as_bool) == Some(true)
                    })
                });
            if secret {
                &["deny"]
            } else {
                &["answer", "deny"]
            }
        }
        _ => &["deny"],
    };
    verbs
        .iter()
        .map(|verb| {
            let args = match *verb {
                "answer" => json!({"answers": null}),
                "approve" | "deny" => json!({"choice_id":null,"feedback":null}),
                _ => json!({}),
            };
            action(
                verb,
                "command.submit",
                json!({
                    "verb":verb, "target":format!("a{agent}"), "expected_generation":generation,
                    "expected_turn_id":turn, "request_id":request, "args":args
                }),
            )
        })
        .collect()
}

fn project_unknown_commands(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let sql = format!(
        "SELECT c.id,c.verb,c.method,c.target,c.generation,c.turn_id,c.created_at,c.state,
                COALESCE((SELECT e.ts FROM events e INDEXED BY owner_inbox_unknown_receipt
                  WHERE e.kind='command.unknown'
                  AND CAST(json_extract(e.data,'$.command_id') AS TEXT)=c.id ORDER BY e.seq DESC LIMIT 1),c.updated_at),
                COALESCE((SELECT MAX(e.seq) FROM events e INDEXED BY owner_inbox_unknown_receipt
                  WHERE e.kind='command.unknown'
                  AND CAST(json_extract(e.data,'$.command_id') AS TEXT)=c.id),0),
                json_extract(c.outcome,'$.stage'),
                EXISTS(SELECT 1 FROM workspaces w JOIN agents a ON a.id=w.agent
                  WHERE w.agent=c.target AND w.start_command_id=c.id AND w.phase='creating'
                    AND c.verb='launch' AND a.state='created' AND a.generation=0
                    AND c.generation=a.generation AND w.target_generation=a.generation+1
                    AND json_type(w.outcome,'$.native_git_write_dispatched')='false'
                    AND COALESCE(json_type(w.outcome,'$.cancel_requested'),'false')='false'),
                (EXISTS(SELECT 1 FROM processes p WHERE p.owner='agent:a'||c.target||'#'||c.generation AND p.state IN ('running','unknown'))),
                EXISTS(SELECT 1 FROM source_state s WHERE s.agent=c.target AND s.generation=c.generation
                  AND s.source NOT IN ('daemon','os','git','workspace_process') AND s.state='open'),
                EXISTS(SELECT 1 FROM commands parent
                  WHERE parent.id=c.parent_command AND c.link_kind='handoff'
                    AND parent.method='swarm.handoff'),
                CASE WHEN c.state='unknown' THEN substr(
                    CASE c.verb
                        WHEN 'compact' THEN json_extract(c.outcome,'$.message')
                        WHEN 'worktree.remove' THEN json_extract(c.outcome,'$.result.message')
                    END,1,1024) END,
                CASE WHEN c.verb='worktree.remove' AND c.state='unknown' THEN c.outcome END,
                EXISTS(SELECT 1 FROM agents a WHERE a.id=c.target AND a.archived=1
                    AND a.state IN ('stopped','failed','lost'))
         FROM commands c WHERE c.state IN ('accepted','queued','dispatched','unknown')
           AND NOT {UNDISPATCHED_SWARM_NOTE_SQL}
           AND NOT EXISTS (SELECT 1 FROM agents check_agent WHERE check_agent.id=c.target
                 AND json_type(check_agent.profile_snapshot, '$._harness_check') IS NOT NULL)"
    );
    let mut stmt = projection_query(db, &sql, "c.id=?1", bindings)?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, i64>(8)?,
                r.get::<_, i64>(9)?,
                r.get::<_, Option<String>>(10)?,
                r.get::<_, bool>(11)?,
                r.get::<_, bool>(12)?,
                r.get::<_, bool>(13)?,
                r.get::<_, bool>(14)?,
                r.get::<_, Option<String>>(15)?,
                r.get::<_, Option<String>>(16)?,
                r.get::<_, bool>(17)?,
            ))
        })
        .map_err(sql_error!())?;
    let mut skipped: Vec<(String, i64)> = Vec::new();
    for row in rows {
        let (
            id,
            verb,
            method,
            target,
            generation,
            turn,
            _created,
            raw_state,
            since,
            seq,
            stage,
            unstarted_workspace,
            process_active,
            source_open,
            owner_handoff_send,
            detail,
            removal_outcome,
            archived_ended,
        ) = row.map_err(sql_error!())?;
        let state = match raw_state.as_str() {
            "accepted" => eliot_core::CommandState::Accepted,
            "queued" => eliot_core::CommandState::Queued,
            "dispatched" => eliot_core::CommandState::Dispatched,
            "unknown" => eliot_core::CommandState::Unknown,
            _ => {
                return Err(crate::Error::new(
                    ErrorCode::Corrupt,
                    "invalid command state",
                ));
            }
        };
        let unknown = state == eliot_core::CommandState::Unknown;
        let stop_turn = if unknown && verb == "stop" {
            let stop = crate::load_command_record(db, &id)?.ok_or_else(|| {
                crate::Error::new(ErrorCode::SourceIntegrity, "Projected stop disappeared")
            })?;
            super::lifecycle::unproven_stop_turn_on(db, &stop)?
        } else {
            None
        };
        if unknown
            && archived_ended
            && stop_turn.is_none()
            && let (Some(agent), Some(generation)) = (target, generation)
            && crate::capacity::has_owned_exit_and_reader_drain_tx(db, agent, generation)?
            && queued_sends_blocked_by(db, agent, generation, &id)?.is_empty()
        {
            if bindings.is_empty() {
                skipped.push((id, since));
            }
            continue;
        }
        let result = liveness::mover(
            &LivenessObject::Command {
                state,
                since,
                owner_item: unknown,
                dispatcher_active: state == eliot_core::CommandState::Queued
                    || process_active
                    || source_open,
                effect_active: process_active || source_open,
            },
            now,
        );
        tally(stats, &result);
        if !unknown {
            if let Mover::Stuck { reason } = result {
                let inspect = action("inspect", "command.get", json!({"id":id}));
                let recommended = match (reason, unstarted_workspace, target) {
                    ("command_without_dispatcher", true, Some(agent)) => Some(action(
                        "stop",
                        "command.submit",
                        json!({"verb":"stop", "target":format!("a{agent}"),
                               "expected_generation":generation, "args":{"force":false}}),
                    )),
                    _ => None,
                };
                let mut choices = recommended
                    .iter()
                    .cloned()
                    .chain([inspect])
                    .collect::<Vec<_>>();
                if owner_handoff_send
                    && verb == "send"
                    && matches!(
                        state,
                        eliot_core::CommandState::Accepted | eliot_core::CommandState::Queued
                    )
                {
                    choices.push(action("cancel", "command.cancel", json!({"command_id":id})));
                }
                let mut projected = item(
                    OwnerInboxKind::Stuck,
                    format!("command:{id}"),
                    format!("state:{raw_state}:updated:{since}:event:{seq}"),
                    now,
                    since,
                    reason,
                    recommended,
                    choices,
                );
                projected.blocks_work = true;
                items.push(projected);
            }
            continue;
        }
        let mut choices = Vec::new();
        let workspace_launch = verb == "launch" && stage.as_deref() == Some("workspace");
        let start_command = matches!(verb.as_str(), "launch" | "resume");
        let pre_delivery_resolution =
            eliot_core::api::CommandResolution::supports_rejected(&verb, turn.is_some());
        let removal_outcome = removal_outcome
            .as_deref()
            .map(crate::decode_json)
            .transpose()?;
        let removal_no_write = removal_outcome
            .as_ref()
            .is_some_and(|outcome| crate::Store::is_no_write_unknown_removal(outcome, &id));
        let legacy_absence = removal_outcome
            .as_ref()
            .is_some_and(|outcome| crate::Store::is_legacy_missing_branch_removal(outcome, &id));
        let mut recommended = None;
        if method == "command.submit" && stop_turn.is_none() {
            let stop_applied_proven = match (verb.as_str(), target, generation) {
                ("stop", Some(agent), Some(generation)) => {
                    crate::capacity::has_owned_exit_and_reader_drain_tx(db, agent, generation)?
                }
                _ => false,
            };
            if stop_applied_proven {
                let applied = action(
                    "applied",
                    "command.resolve",
                    json!({
                        "command_id":id,"as":"applied",
                        "reason":"Store proves owned processes exited and the native reader drained."
                    }),
                );
                recommended = Some(applied.clone());
                choices.push(applied);
            } else if !start_command && (verb != "worktree.remove" || legacy_absence) {
                let negative_resolution = if pre_delivery_resolution {
                    "rejected"
                } else {
                    "failed"
                };
                for resolution in ["applied", negative_resolution] {
                    choices.push(action(
                        resolution,
                        "command.resolve",
                        json!({
                            "command_id":id,"as":resolution,"reason":null
                        }),
                    ));
                }
            } else {
                choices.push(action(
                    "failed",
                    "command.resolve",
                    json!({
                        "command_id":id,"as":"failed","reason":null
                    }),
                ));
            }
        }
        let reason = if stop_turn.is_some() {
            "stop_turn_outcome_unproven"
        } else if workspace_launch {
            "workspace_launch_unknown_requires_guarded_readback"
        } else if verb == "stop" && recommended.is_some() {
            "stop_exit_and_reader_drain_proven"
        } else {
            "unknown_command_needs_owner_outcome"
        };
        let mut projected = item(
            OwnerInboxKind::UnknownCommand,
            id,
            format!("generation:{generation:?}:turn:{turn:?}:event:{seq}"),
            now,
            since,
            reason,
            recommended,
            choices,
        );
        projected.detail = detail;
        if let (Some(turn_id), Some(agent), Some(generation)) = (stop_turn, target, generation) {
            projected.blocks_work = true;
            projected.outcome_unknown = true;
            projected.detail = Some(format!(
                "Stop is waiting for the terminal outcome of turn {turn_id} in a{agent} generation {generation}."
            ));
            projected.instructions = Some(
                "Read the exact turn in the retained native session. Use the Unknown Turn item's resolution action once you verify its terminal outcome. Swarm will recheck the original stop from retained evidence."
                    .to_owned(),
            );
        } else if reason == "stop_exit_and_reader_drain_proven" {
            projected.instructions = Some(
                "Owned processes exited and the reader drained for this Stop. Reconciliation can complete it as applied. Use `swarm cmd settle-stopped` to review the retained proof."
                    .to_owned(),
            );
        } else if method == "command.submit" {
            let check = match verb.as_str() {
                "worktree.remove" if legacy_absence => Some((
                    "Check the exact path, Git registration and branch in the source repository. The guarded completion action requires all three to be absent. Assert failure only if the checkout and registration both remain.",
                    true,
                )),
                "worktree.remove" if removal_no_write => Some((
                    "The retained marker proves Git never ran. Check the exact checkout and its registration with `git worktree list --porcelain` in the source repository. If both remain, the removal failed. If both are absent, check the recorded branch and let the guarded absence readback complete it.",
                    false,
                )),
                "worktree.remove" => Some((
                    "Git may have run. Compare the recorded checkout path on disk with `git worktree list --porcelain` in the source repository. If both are absent, leave the outcome for guarded completion readback. Assert failure only when the checkout and registration both remain and the evidence rules out a removal effect. Leave inconsistent or unreadable results unknown.",
                    false,
                )),
                "resume" => Some((
                    "Check the exact native session and attempt for a refusal. A newer generation alone cannot establish the previous result.",
                    false,
                )),
                "stop" => Some((
                    "Check exact-generation process exit and native reader drain. For proven exit use `swarm cmd settle-stopped` to review that evidence.",
                    false,
                )),
                "attention.emit" => Some((
                    "Check whether the Store committed this exact attention event or rejected its subject before insertion.",
                    true,
                )),
                "inject" => Some((
                    "Check the original consumer and application point for a matching committed context receipt.",
                    true,
                )),
                "send" => Some((
                    "Check the original generation's native session for an input receipt bound to this Send. Plugin exit and a terminal for an earlier input leave this Send unknown.",
                    true,
                )),
                "steer" => Some((
                    "Check the exact turn for a native delivery or hook receipt bound to this Steer. A timeout and the turn's terminal leave delivery unknown.",
                    true,
                )),
                "interrupt" => Some((
                    "Check the captured generation and turn for a native interrupt receipt bound to this command. A turn terminal or process exit alone leaves delivery unknown. If a linked fallback Stop has owned exit and reader-drain proof, review it with `swarm cmd settle-stopped`.",
                    true,
                )),
                _ => None,
            };
            if let Some((check, allow_completed)) = check {
                let id = &projected.subject;
                let (status, evidence) = if pre_delivery_resolution {
                    ("rejected", "a proven refusal before native delivery")
                } else {
                    ("failed", "a verified failure")
                };
                let mut instructions = format!(
                    "{check} For {evidence}, run `swarm cmd resolve {id} --status {status} --reason \"<verified evidence>\"`."
                );
                if allow_completed {
                    instructions.push_str(&format!(
                        " For a verified effect, run `swarm cmd resolve {id} --status completed --reason \"<verified evidence>\"`."
                    ));
                }
                projected.instructions = Some(instructions);
            }
        }
        if let (Some(agent), Some(generation)) = (target, generation) {
            let queued = queued_sends_blocked_by(db, agent, generation, &projected.subject)?;
            if !queued.is_empty() {
                projected.blocks_work = true;
                let fence = format!(
                    "Unknown command {} ({verb}) closes the SEND outcome gate for queued SENDs: {}",
                    projected.subject,
                    queued
                        .iter()
                        .map(|(id, verb)| format!("{id} ({verb})"))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                projected.detail = Some(match projected.detail {
                    Some(message) => format!("{message}\n{fence}"),
                    None => fence,
                });
            }
        }
        items.push(projected);
    }
    if !skipped.is_empty() {
        items.push(archived_unknown_item(
            OwnerInboxKind::UnknownCommand,
            ARCHIVED_UNKNOWN_COMMANDS_SUBJECT,
            "archived_unknown_commands_retained",
            &skipped,
            now,
            "No action is required: these commands stay unknown because their generations ended and were archived with proven owned exit and drained readers. If you can verify an exact outcome from retained history, resolve the individual receipt.",
        ));
    }
    Ok(())
}

fn project_unknown_restores(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut statement = projection_query(
        db,
        "SELECT r.id,r.workspace,r.common_dir,w.created_at,r.applying,
                r.writer_boot IS NOT NULL,r.custody_error
         FROM checkpoint_restore_intents r JOIN writes w ON w.id = r.id
         WHERE w.result <> 'null'",
        "r.id = ?1",
        bindings,
    )?;
    let rows = statement
        .query_map(bindings, |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, bool>(4)?,
                row.get::<_, bool>(5)?,
                row.get::<_, Option<String>>(6)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (id, workspace, common_dir, created_at, applying, armed, custody_error) =
            row.map_err(sql_error!())?;
        let reason = if custody_error.is_some() {
            "checkpoint_restore_writer_custody_check_failed"
        } else if armed {
            "checkpoint_restore_writer_exit_unproven"
        } else {
            "checkpoint_restore_needs_owner_inspection"
        };
        let choices = vec![action(
            "release_after_inspection",
            "checkpoint.restore.release",
            json!({"restore_id": id}),
        )];
        tally(stats, &Mover::Parked { reason });
        let mut restore = item(
            OwnerInboxKind::UnknownCommand,
            format!("checkpoint_restore:{id}"),
            format!("applying:{applying}:armed:{armed}:custody:{custody_error:?}"),
            now,
            created_at,
            reason,
            None,
            choices,
        );
        let workspace = eliot_core::display_path(&workspace);
        restore.detail = Some(match custody_error {
            Some(code) => format!(
                "{workspace}; Git common directory {} ({code})",
                eliot_core::display_path(&common_dir)
            ),
            None => format!(
                "{workspace}; Git common directory {}",
                eliot_core::display_path(&common_dir)
            ),
        });
        restore.instructions = Some(if armed {
            "Inspect the original checkout and its Git common directory. Release the reservation only after the original restore writer is proven closed and the worktree and index have been inspected."
        } else {
            "Inspect the original checkout and its Git common directory, including the worktree and index, before releasing the restore reservation."
        }.to_owned());
        items.push(restore);
    }
    Ok(())
}

fn project_unknown_turns(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT t.agent,t.generation,t.turn_id,COALESCE(t.completed_at,t.started_at,a.updated_at),
                COALESCE((SELECT e.seq FROM events e INDEXED BY owner_inbox_turn_events
                  WHERE e.agent=t.agent AND e.generation=t.generation
                  AND json_type(e.data,'$.turn_id')='text'
                  AND CAST(json_extract(e.data,'$.turn_id') AS TEXT)=t.turn_id
                  ORDER BY e.seq DESC LIMIT 1),0),
                a.archived=1 AND a.state IN ('stopped','failed','lost')
         FROM turns t CROSS JOIN agents a INDEXED BY owner_inbox_ordinary_agent ON a.id=t.agent
         WHERE t.state='unknown' AND a.observe_only=0
           AND json_type(a.profile_snapshot, '$._harness_check') IS NULL",
        "t.agent=?1 AND t.generation=?2 AND t.turn_id=?3",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, bool>(5)?,
            ))
        })
        .map_err(sql_error!())?;
    let mut skipped: Vec<(String, i64)> = Vec::new();
    for row in rows {
        let (agent, generation, turn, since, seq, archived_ended) = row.map_err(sql_error!())?;
        if archived_ended
            && crate::capacity::has_owned_exit_and_reader_drain_tx(db, agent, generation)?
            && queued_sends_blocked_by(db, agent, generation, &turn)?.is_empty()
        {
            if bindings.is_empty() {
                skipped.push((format!("a{agent}:g{generation}:{turn}"), since));
            }
            continue;
        }
        let result = liveness::mover(
            &LivenessObject::Turn {
                state: eliot_core::TurnState::Unknown,
                since,
                owner_item: true,
                executor_active: false,
            },
            now,
        );
        tally(stats, &result);
        let choices = ["completed", "failed", "interrupted"].into_iter().map(|status| action(status, "turn.resolve", json!({
            "agent":format!("a{agent}"),"generation":generation,"turn_id":turn,"status":status,"reason":null
        }))).collect();
        let mut projected = item(
            OwnerInboxKind::UnknownTurn,
            format!("a{agent}:g{generation}:{turn}"),
            format!("event:{seq}"),
            now,
            since,
            "unknown_turn_needs_owner_outcome",
            None,
            choices,
        );
        projected.instructions = Some(format!(
            "Determine the exact terminal outcome from the retained native session and history for this turn. Then run `swarm turn resolve a{agent} --generation {generation} --turn-id {turn} --status <completed|failed|interrupted> --reason \"<verified evidence>\"`. Never resolve a turn that is still running."
        ));
        let queued = queued_sends_blocked_by(db, agent, generation, &turn)?;
        if !queued.is_empty() {
            projected.blocks_work = true;
            projected.detail = Some(format!(
                "Unknown turn {turn} closes the SEND outcome gate for queued SENDs: {}",
                queued
                    .iter()
                    .map(|(id, verb)| format!("{id} ({verb})"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        items.push(projected);
    }
    if !skipped.is_empty() {
        items.push(archived_unknown_item(
            OwnerInboxKind::UnknownTurn,
            ARCHIVED_UNKNOWN_TURNS_SUBJECT,
            "archived_unknown_turns_retained",
            &skipped,
            now,
            "No action is required: these turns stay unknown because their generations ended and were archived with proven owned exit and drained readers. If you can verify an exact terminal outcome from the retained native session and history, resolve the individual turn.",
        ));
    }
    Ok(())
}

fn project_restart_capacity(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    _stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let query = format!(
        "SELECT a.id,a.generation,COALESCE(e.ts,a.updated_at),COALESCE(e.seq,0),
                json_extract(e.data,'$.missing')
         FROM agents a LEFT JOIN events e ON e.seq=(
           SELECT retained.seq FROM events retained
           WHERE retained.agent=a.id AND retained.generation=a.generation
             AND retained.kind='capacity.retained' AND retained.source='daemon'
           ORDER BY retained.seq DESC LIMIT 1)
         WHERE {}",
        super::capacity::RESTART_RETAINED_RESERVATION,
    );
    let mut statement = projection_query(db, &query, "a.id=?1 AND a.generation=?2", bindings)?;
    let mut rows = statement.query(bindings).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let agent = format!("a{}", row.get::<_, i64>(0).map_err(sql_error!())?);
        let generation: i64 = row.get(1).map_err(sql_error!())?;
        let since: i64 = row.get(2).map_err(sql_error!())?;
        let seq: i64 = row.get(3).map_err(sql_error!())?;
        let missing: Option<String> = row.get(4).map_err(sql_error!())?;
        let adoption_thread = format!("runtime-adoption:agent:{agent}:{generation}");
        let adoption_envelope = super::coordination::owner_wait_delivery_on(db, &adoption_thread)?
            .map(|delivery| super::coordination::owner_wait_envelope_on(db, delivery))
            .transpose()?;
        let revision = adoption_envelope.as_ref().map_or_else(
            || format!("event:{seq}"),
            |envelope| format!("event:{seq}:adoption:{}", envelope.id),
        );
        let mut entry = item(
            OwnerInboxKind::Stuck,
            format!("restart-capacity:{agent}:g{generation}"),
            revision,
            now,
            since,
            RESTART_CAPACITY_NEEDS_OWNER,
            None,
            vec![action("inspect", "agent.get", json!({"id":agent}))],
        );
        entry.detail = Some(format!(
            "{agent} generation {generation} still holds a capacity reservation."
        ));
        entry.instructions = Some(match missing {
            Some(missing) => format!("Inspect the Agent and its custody evidence. The last probe reported {}. Swarm will release capacity after proving process exit and source drain.", eliot_core::reason_words(&missing)),
            None => "Inspect the Agent and its custody evidence. Swarm will release capacity after proving process exit and source drain.".to_owned(),
        });
        if let Some(envelope) = adoption_envelope {
            entry.detail = Some(format!(
                "{} Runtime adoption also remains unresolved: {}",
                entry.detail.as_deref().unwrap_or_default(),
                envelope.wait.reason
            ));
            entry.envelope = Some(envelope);
        }
        entry.blocks_work = true;
        items.push(entry);
    }
    Ok(())
}

/// A successor is working after a turn that may have left partial effects.
fn project_switch_fences(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT c.id, c.updated_at
         FROM (
             SELECT DISTINCT switch_command
             FROM switch_checkout_owners
             WHERE switch_command IS NOT NULL
         ) fenced
         CROSS JOIN commands c ON c.id = fenced.switch_command
         WHERE c.method = 'swarm.switch'
           AND c.state IN ('unknown','failed','rejected','cancelled')",
        "c.id = ?1",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (id, updated) = row.map_err(sql_error!())?;
        stats.stuck += 1;
        *stats
            .reasons
            .entry(SWITCH_FENCE_NEEDS_OWNER.to_owned())
            .or_insert(0) += 1;
        let choices = vec![
            action("inspect", "command.get", json!({"id":id})),
            action(
                "release_checkout",
                "command.resolve",
                json!({"command_id":id,"as":"failed","reason":null}),
            ),
        ];
        let mut projected = item(
            OwnerInboxKind::Stuck,
            format!("switch:{id}"),
            format!("fence:{updated}"),
            now,
            updated,
            SWITCH_FENCE_NEEDS_OWNER,
            None,
            choices,
        );
        projected.blocks_work = true;
        items.push(projected);
    }
    Ok(())
}

/// A settled uncertain handoff needs no Owner decision once the recorded
/// successor ended cleanly: it ran at least one turn, every turn completed,
/// no command still needs an outcome, and no Goal is active or blocked.
/// This retires only the notice; linked unknown commands and turns keep
/// their own items, and uncertain effects are never settled here.
fn successor_resolved(db: &Connection, successor: &str) -> eliot_core::Result<bool> {
    let Some(id) = successor
        .strip_prefix('a')
        .and_then(|id| id.parse::<i64>().ok())
    else {
        return Ok(false);
    };
    let (total, completed): (i64, i64) = db
        .query_row(
            "SELECT COUNT(*), COALESCE(SUM(state = 'completed'), 0) FROM turns WHERE agent = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error!())?;
    if total == 0 || completed != total {
        return Ok(false);
    }
    let pending: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM commands WHERE target = ?1
             AND state IN ('accepted','queued','dispatched','unknown')",
            [id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if pending != 0 {
        return Ok(false);
    }
    let open: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM goals WHERE agent = ?1
             AND json_extract(state, '$.status') IN ('active','blocked')",
            [id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    Ok(open == 0)
}

fn project_handoffs(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT e.seq, e.ts, CAST(json_extract(e.data,'$.switch_command') AS TEXT),
                CAST(json_extract(e.data,'$.continued_to') AS TEXT)
         FROM events e INDEXED BY events_kind
         LEFT JOIN commands c ON c.id = json_extract(e.data,'$.task_command')
             AND c.target = e.agent AND c.generation = e.generation
         LEFT JOIN turns t ON t.agent = c.target AND t.generation = c.generation
             AND t.turn_id = c.turn_id
         LEFT JOIN agents source ON source.id = e.agent
         WHERE e.kind = 'handoff.settled' AND json_extract(e.data,'$.uncertain') = 1
           AND json_extract(e.data,'$.state') = 'applied'
           AND NOT COALESCE(source.archived = 1, 0)
           AND NOT COALESCE(
               t.state = 'completed' OR (
                 json_type(source.profile_snapshot, '$._harness_check') IS NULL
                 AND (c.state = 'unknown' OR t.state = 'unknown')
               ), 0)",
        "CAST(json_extract(e.data,'$.switch_command') AS TEXT) = ?1",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (seq, since, switch, successor) = row.map_err(sql_error!())?;
        if successor_resolved(db, &successor)? {
            continue;
        }
        let mut notice = item(
            OwnerInboxKind::Handoff,
            switch,
            format!("event:{seq}"),
            now,
            since,
            "handoff_after_uncertain_turn",
            None,
            vec![action("inspect", "agent.get", json!({"id": successor}))],
        );
        notice.outcome_unknown = true;
        items.push(notice);
    }
    let mut stmt = projection_query(
        db,
        "SELECT e.seq, e.ts, a.id, a.generation, json_extract(e.data,'$.message'),
                json_extract(e.data,'$.reason'),
                a.harness, a.profile,
                CASE WHEN json_type(a.profile_snapshot,'$.account') = 'text'
                    THEN json_extract(a.profile_snapshot,'$.account') END,
                json_extract(e.data,'$.switch_command'),
                CASE WHEN json_extract(e.data,'$.reason') = 'cyber_policy' THEN COALESCE(
                    CASE WHEN json_type(e.data,'$.refusal_event_seq') = 'integer'
                        THEN json_extract(e.data,'$.refusal_event_seq') END,
                    (SELECT json_extract(queued.data,'$.refusal_event_seq')
                       FROM events queued INDEXED BY events_agent
                      WHERE queued.agent = e.agent AND queued.generation = e.generation
                        AND queued.kind = 'handoff.queued' AND queued.seq < e.seq
                        AND json_type(queued.data,'$.refusal_event_seq') = 'integer'
                        AND json_extract(queued.data,'$.switch_command') = json_extract(e.data,'$.switch_command')
                      ORDER BY queued.seq DESC LIMIT 1)) END
         FROM events e INDEXED BY events_kind
         JOIN agents a ON a.id = e.agent AND a.generation = e.generation
         WHERE e.kind = 'handoff.waiting' AND a.archived = 0
           AND NOT EXISTS(SELECT 1 FROM agent_successors s WHERE s.agent = a.id)
           AND ((json_extract(e.data,'$.withheld_routes_blocked') = 1 AND a.state IN ('idle','lost','failed','stopped'))
                OR (a.state IN ('idle','stopped','lost','failed') AND EXISTS (
                    SELECT 1 FROM commands sw WHERE sw.id=json_extract(e.data,'$.switch_command')
                      AND sw.method='swarm.switch' AND sw.state IN ('rejected','failed','unknown')
                      AND json_extract(sw.args,'$.from')='a' || a.id
                      AND json_extract(sw.args,'$.from_generation')=a.generation))
                OR (json_extract(e.data,'$.reason') = 'session_lost' AND a.state IN ('lost','failed'))
                OR (json_extract(e.data,'$.reason') = 'provider_hold' AND a.state = 'idle')
                OR (json_extract(e.data,'$.reason') = 'provider_response_withheld'
                    AND a.state IN ('idle','lost','failed')
                    AND EXISTS(SELECT 1 FROM events withheld INDEXED BY events_agent
                        WHERE withheld.agent = e.agent AND withheld.generation = e.generation
                          AND withheld.kind = 'provider.response_withheld'
                          AND json_type(withheld.data,'$.turn_id') = 'text'
                          AND json_extract(withheld.data,'$.turn_id') <> ''
                          AND json_type(withheld.data,'$.task_command') = 'text'
                          AND json_extract(withheld.data,'$.task_command') <> ''
                           AND withheld.seq < e.seq))
                OR (json_extract(e.data,'$.reason') = 'cyber_policy'
                     AND e.source = 'daemon' AND a.state IN ('idle','lost','failed','stopped')))
           AND NOT EXISTS(SELECT 1 FROM events newer INDEXED BY events_agent
               WHERE newer.agent = a.id AND newer.generation = a.generation AND newer.seq > e.seq
                 AND newer.kind IN ('handoff.waiting','handoff.queued','handoff.settled'))
           AND NOT (
             json_extract(e.data,'$.reason') = 'session_lost'
             AND json_extract(e.data,'$.waiting_turn') IS NULL
             AND a.generation = 1 AND a.state = 'failed'
             AND EXISTS(SELECT 1 FROM commands launch WHERE launch.target=a.id
               AND launch.generation=a.generation AND launch.verb='launch' AND launch.state='failed'
               AND json_extract(launch.outcome,'$.unspawned_start') = 1
               AND launch.updated_at <= e.ts)
             AND NOT EXISTS(SELECT 1 FROM turns t WHERE t.agent=a.id AND t.generation=a.generation)
             AND NOT EXISTS(SELECT 1 FROM commands c WHERE c.target=a.id AND c.generation=a.generation
               AND c.verb='send' AND NOT (c.state='cancelled'
                 AND COALESCE(json_extract(c.outcome,'$.reason') = 'launch_failed', 0)))
             AND NOT EXISTS(SELECT 1 FROM goals g WHERE g.agent=a.id AND g.generation=a.generation
               AND json_extract(g.state,'$.status') IN ('active','blocked'))
           )
           AND NOT (
             EXISTS(SELECT 1 FROM turns t WHERE t.agent=a.id AND t.generation=a.generation
               AND t.turn_id=json_extract(e.data,'$.waiting_turn') AND t.state='completed')
             AND NOT EXISTS(SELECT 1 FROM turns t WHERE t.agent=a.id AND t.generation=a.generation
               AND t.state IN ('running','unknown'))
             AND NOT EXISTS(SELECT 1 FROM commands c WHERE c.target=a.id AND c.generation=a.generation
               AND c.verb='send' AND c.state IN ('accepted','queued','dispatched','unknown'))
             AND NOT EXISTS(SELECT 1 FROM goals g WHERE g.agent=a.id AND g.generation=a.generation
               AND json_extract(g.state,'$.status') IN ('active','blocked'))
           )
           AND ((json_extract(e.data,'$.reason') NOT IN ('provider_response_withheld','cyber_policy')
                    AND json_extract(e.data,'$.switch_command') IS NULL)
                OR (NOT EXISTS(SELECT 1 FROM events newer_success INDEXED BY events_agent
                        WHERE newer_success.agent = a.id AND newer_success.generation = a.generation
                          AND newer_success.seq > e.seq
                          AND newer_success.kind = 'provider.failover_settled'
                          AND json_extract(newer_success.data,'$.state') = 'applied')
                    AND NOT EXISTS(SELECT 1 FROM events newer_turn INDEXED BY events_agent
                        WHERE newer_turn.agent = a.id AND newer_turn.generation = a.generation
                          AND newer_turn.seq > e.seq
                          AND newer_turn.kind IN ('turn.started','turn.completed'))))",
        "'waiting:a' || a.id || ':g' || a.generation = ?1",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, Option<String>>(9)?,
                r.get::<_, Option<i64>>(10)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (
            seq,
            since,
            agent,
            generation,
            message,
            reason,
            harness,
            profile,
            account,
            switch,
            refusal,
        ) = row.map_err(sql_error!())?;
        if let Some(refusal) = refusal {
            // Both kinds of wait can outlive the refusal event in the journal.
            // Reuse the exact projection so a link alone never hides a wait.
            let mut replacement = Vec::new();
            project_cyber_policy_refusals(db, now, &mut replacement, stats, &[&refusal])?;
            let subject = format!("refusal:a{agent}:g{generation}:{refusal}");
            if replacement.iter().any(|item| item.subject == subject) {
                continue;
            }
        }
        if reason == "provider_hold" && switch.is_none() {
            let Some(agent) = crate::load_agent_by_num(db, agent)? else {
                continue;
            };
            if super::provider_holds::handoff_provider_holds(db, &agent)?.is_empty() {
                continue;
            }
        }
        let inspect = action("inspect", "agent.get", json!({"id":format!("a{agent}")}));
        let review = action(
            "review_profiles",
            "settings.read",
            json!({"sections":["profiles","routing"]}),
        );
        let mut projected = item(
            OwnerInboxKind::Handoff,
            format!("waiting:a{agent}:g{generation}"),
            format!("event:{seq}"),
            now,
            since,
            &message,
            None,
            vec![inspect, review],
        );
        projected.blocks_work = true;
        projected.group = Some(eliot_core::api::OwnerInboxGroup {
            id: format!(
                "routing:{}",
                eliot_core::api::inference::sha256_hex(
                    json!([reason, harness, profile, account, message])
                        .to_string()
                        .as_bytes(),
                )
            ),
            affected: 1,
        });
        items.push(projected);
    }
    Ok(())
}

/// A later turn changes handoff eligibility, but it does not answer the refusal.
fn project_cyber_policy_refusals(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    _stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT e.seq, e.ts, e.agent, e.generation, a.generation,
                json_extract(e.data,'$.turn_id'), json_extract(e.data,'$.message'),
                json_extract(wait.data,'$.message'), sw.state, json_extract(sw.outcome,'$.error_reason'),
                EXISTS(SELECT 1 FROM goal_markers g WHERE g.agent = e.agent
                       AND (g.state = 'running' OR (g.state = 'unknown'
                            AND a.state NOT IN ('stopped','failed','lost')))),
                later.seq IS NOT NULL, later_send.id,
                (SELECT c.id FROM commands c INDEXED BY commands_target
                 WHERE c.target = e.agent AND c.generation = e.generation
                   AND c.verb = 'send' AND c.principal = 'owner' AND c.state IN ('accepted','queued')
                   AND c.id IS NOT json_extract(e.data,'$.task_command')
                 ORDER BY c.created_at, c.rowid LIMIT 1)
         FROM events e INDEXED BY events_kind
         JOIN agents a ON a.id = e.agent
         LEFT JOIN events later ON later.seq = (
             SELECT next.seq FROM events next INDEXED BY events_agent
             WHERE next.agent = e.agent AND next.generation = e.generation AND next.seq > e.seq
               AND next.kind IN ('turn.started','turn.completed')
               AND json_extract(next.data,'$.turn_id') <> json_extract(e.data,'$.turn_id')
             ORDER BY next.seq LIMIT 1)
         LEFT JOIN commands later_send ON later_send.id = COALESCE(json_extract(later.data,'$.command_id'),
                                                                    json_extract(later.cause,'$.command_id'))
           AND later_send.target = e.agent AND later_send.generation = e.generation
           AND later_send.turn_id = json_extract(later.data,'$.turn_id')
           AND later_send.verb = 'send' AND later_send.principal = 'owner'
           AND later_send.id IS NOT json_extract(e.data,'$.task_command')
         LEFT JOIN events queued ON queued.seq = (
             SELECT q.seq FROM events q INDEXED BY events_handoff_generation
             WHERE q.agent = e.agent AND q.generation = e.generation AND q.seq > e.seq
               AND q.kind IN ('handoff.queued','handoff.settled','handoff.waiting')
               AND q.kind = 'handoff.queued' AND json_extract(q.data,'$.refusal_event_seq') = e.seq
             ORDER BY q.seq DESC LIMIT 1)
         LEFT JOIN commands sw ON sw.id = json_extract(queued.data,'$.switch_command')
         LEFT JOIN events wait ON wait.seq = (
             SELECT w.seq FROM events w INDEXED BY events_handoff_generation
             WHERE w.agent = e.agent AND w.generation = e.generation AND w.seq > e.seq
               AND w.kind IN ('handoff.queued','handoff.settled','handoff.waiting')
               AND w.kind = 'handoff.waiting' AND json_extract(w.data,'$.reason') = 'cyber_policy'
               AND (json_extract(w.data,'$.refusal_event_seq') = e.seq
                    OR (json_extract(w.data,'$.refusal_event_seq') IS NULL
                        AND json_extract(w.data,'$.switch_command') = json_extract(queued.data,'$.switch_command')))
             ORDER BY w.seq DESC LIMIT 1)
         WHERE e.kind = 'provider.cyber_policy_refused' AND e.source = 'daemon' AND a.archived = 0
           AND json_type(e.data,'$.turn_id') = 'text'
           AND NOT EXISTS(SELECT 1 FROM events settled INDEXED BY events_handoff_generation
               WHERE settled.agent = e.agent AND settled.generation = e.generation
                 AND settled.seq > queued.seq
                 AND settled.kind IN ('handoff.queued','handoff.settled','handoff.waiting')
                 AND settled.kind = 'handoff.settled' AND json_extract(settled.data,'$.state') = 'applied'
                 AND json_extract(settled.data,'$.switch_command') = json_extract(queued.data,'$.switch_command'))",
        "e.seq = CAST(?1 AS INTEGER)",
        bindings,
    )?;
    let mut rows = stmt.query(bindings).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let seq: i64 = row.get(0).map_err(sql_error!())?;
        let since: i64 = row.get(1).map_err(sql_error!())?;
        let agent = super::format_agent_id(row.get(2).map_err(sql_error!())?);
        let generation: i64 = row.get(3).map_err(sql_error!())?;
        let current_generation: i64 = row.get(4).map_err(sql_error!())?;
        let turn: String = row.get(5).map_err(sql_error!())?;
        let native_message: Option<String> = row.get(6).map_err(sql_error!())?;
        let wait_message: Option<String> = row.get(7).map_err(sql_error!())?;
        let switch_state: Option<String> = row.get(8).map_err(sql_error!())?;
        let switch_error: Option<String> = row.get(9).map_err(sql_error!())?;
        let goal_round_open: bool = row.get(10).map_err(sql_error!())?;
        let later_turn: bool = row.get(11).map_err(sql_error!())?;
        let later_command: Option<String> = row.get(12).map_err(sql_error!())?;
        let pending_send: Option<String> = row.get(13).map_err(sql_error!())?;
        let (reason, blocks_work) = match switch_state.as_deref() {
            Some("accepted" | "queued" | "dispatched") => {
                ("Automatic handoff is in progress", false)
            }
            Some("unknown") => ("The automatic handoff outcome is unknown", true),
            _ if later_turn => ("A later turn started on the source Agent", true),
            _ if generation != current_generation => {
                ("The source Agent moved to another generation", true)
            }
            _ if goal_round_open => ("The source Agent has an unresolved legacy Goal round", true),
            _ => match wait_message.as_deref().or(switch_error.as_deref()) {
                Some(message) => (message, true),
                None if pending_send.is_some() => (
                    "An independent Owner SEND is queued on the source Agent",
                    false,
                ),
                None => ("No automatic handoff outcome has been recorded", false),
            },
        };
        let mut choices = vec![action("inspect", "agent.get", json!({"id": agent}))];
        if let Some(id) = pending_send.or(later_command) {
            choices.push(action("inspect_command", "command.get", json!({"id": id})));
        }
        let mut notice = item(
            OwnerInboxKind::Handoff,
            format!("refusal:{agent}:g{generation}:{seq}"),
            format!("event:{seq}"),
            now,
            since,
            &format!("Provider cyber-policy refusal. {reason}"),
            None,
            choices,
        );
        notice.detail = Some(match native_message {
            Some(message) => format!("{agent} generation {generation}, turn {turn}. {message}"),
            None => format!("{agent} generation {generation}, turn {turn}"),
        });
        notice.blocks_work = blocks_work;
        notice.outcome_unknown = switch_state.as_deref() == Some("unknown");
        items.push(notice);
    }
    Ok(())
}

/// Work that a lost session or a removed directory could still cost.
fn project_work_not_in_git(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    _stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT c.agent, c.generation, c.state, c.updated_at, c.error,
                w.requested_branch, c.paths, a.workspace
         FROM git_checkpoints c CROSS JOIN agents a ON a.id = c.agent AND a.generation = c.generation
         LEFT JOIN workspaces w ON w.agent = c.agent AND w.target_generation = c.generation
         WHERE a.archived = 0
           AND (c.state = 'failed'
                OR (c.state = 'snapshot' AND a.state IN ('stopped','lost','failed')))
           AND NOT EXISTS(SELECT 1 FROM events x INDEXED BY events_generation_custody
               WHERE x.kind = 'agent.handed_off' AND x.agent = c.agent
                 AND x.generation = c.generation)",
        "c.agent = ?1 AND c.generation = ?2",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (agent, generation, state, since, error, branch, paths, workspace) =
            row.map_err(sql_error!())?;
        let reason = if state == "failed" {
            "checkpoint_failed"
        } else {
            "ended_with_uncommitted_work"
        };
        let mut checkpoint = item(
            OwnerInboxKind::WorkNotInGit,
            format!("a{agent}:g{generation}:checkpoint"),
            format!("{state}:{since}"),
            now,
            since,
            reason,
            None,
            vec![action(
                "inspect",
                "agent.get",
                json!({"id": format!("a{agent}")}),
            )],
        );
        checkpoint.detail = error;
        let paths = super::decode_json(&paths)?;
        let paths = paths
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>();
        checkpoint.instructions = Some(format!(
            "Inspect the checkpoint for {}. Recorded paths are {}.",
            branch.as_deref().unwrap_or(&workspace),
            if paths.is_empty() {
                "unavailable".into()
            } else {
                paths.join(", ")
            }
        ));
        items.push(checkpoint);
    }
    drop(stmt);
    let mut stmt = projection_query(
        db,
        "SELECT w.agent, w.target_generation, w.updated_at, w.repo_path, w.worktree_path,
                w.requested_branch, c.checkpoint_ref, w.outcome, c.state IS NULL
         FROM workspaces w JOIN agents a ON a.id = w.agent
         LEFT JOIN git_checkpoints c
             ON c.agent = w.agent AND c.generation = w.target_generation
         WHERE w.phase = 'removed' AND a.archived = 0
           AND json_extract(w.outcome,'$.result.directory_absent_before_remove') = 1
           AND (c.state = 'snapshot'
                OR (json_extract(w.outcome,'$.last_available_git_observation.dirty') = 1
                    AND (json_extract(w.outcome,'$.work_in_git.observation_seq') IS NULL
                         OR json_extract(w.outcome,'$.work_in_git.dirty_digest') IS NOT
                            json_extract(w.outcome,'$.last_available_git_observation.dirty_digest')
                         OR json_extract(w.outcome,'$.work_in_git.head') IS NOT
                            json_extract(w.outcome,'$.last_available_git_observation.head'))))",
        "w.agent = ?1 AND w.target_generation = ?2",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, bool>(8)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (agent, generation, since, repo, worktree, branch, checkpoint, outcome, no_checkpoint) =
            row.map_err(sql_error!())?;
        let outcome: Value = super::decode_json(&outcome)?;
        let observed = super::owner_decisions::recorded_missing_work(
            db, agent, generation, &worktree, &outcome,
        )?;
        let agent = format!("a{agent}");
        let mut choices = vec![action("inspect", "agent.get", json!({"id": &agent}))];
        if let Some(observed) = &observed
            && no_checkpoint
            && observed.supports_reconciliation()
        {
            choices.push(action(
                "verify_commit",
                "workspace.verify_work_commit",
                json!({
                    "agent": &agent,
                    "generation": generation,
                    "observation_seq": observed.seq,
                    "retained_ref": null,
                    "commit": null
                }),
            ));
        }
        let mut missing = item(
            OwnerInboxKind::WorkNotInGit,
            format!("{agent}:g{generation}:worktree"),
            format!("removed:{since}"),
            now,
            since,
            "worktree_missing_with_uncommitted_work",
            None,
            choices,
        );
        let paths = observed.as_ref().map(|observation| {
            observation
                .dirty
                .iter()
                .map(|entry| entry.path.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        });
        missing.instructions = Some(if let Some(checkpoint) = checkpoint.as_deref() {
            format!(
                "Inspect the original checkout for {branch} at {} and resolve its Git common directory. The registered checkpoint ref {checkpoint} remains available for readback. Recover the recorded paths manually from retained history or a worktree backup. Recorded paths are {}.",
                eliot_core::display_path(&repo),
                paths.as_deref().unwrap_or("unavailable")
            )
        } else {
            format!(
                "Inspect the original checkout for {branch} at {} and resolve its Git common directory. Recover the listed paths from retained history or a worktree backup. Recorded paths are {}.",
                eliot_core::display_path(&repo),
                paths.as_deref().unwrap_or("unavailable")
            )
        });
        items.push(missing);
    }
    Ok(())
}

fn project_holds(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(db,
        "SELECT h.scope,h.kind,h.retry_after,h.probe_command,h.state,h.held_since,h.next_probe_at,
                h.automatic_probes,h.probe_outcome_unknown,
                h.updated_at,
                COALESCE((SELECT MAX(e.seq) FROM events e WHERE CAST(json_extract(e.data,'$.scope') AS TEXT)=h.scope
                  AND e.kind IN ('provider.hold_updated','provider.hold_probe_started','provider.hold_probe_budget_exhausted',
                    'provider.hold_probe_outcome_unknown','provider.hold_cleared','provider.hold_probe_deferred')),0),
                EXISTS(SELECT 1 FROM commands c WHERE c.id=h.probe_command AND c.state IN ('accepted','queued','dispatched')),
                h.source, m.delivery_id, h.task_probe_op IS NOT NULL,
                CASE WHEN h.task_only=1 THEN m.text END
         FROM provider_holds h
         LEFT JOIN messages m ON m.thread='hold:' || h.scope
            AND m.recipient=0 AND m.owner_wait_closed_at IS NULL
         WHERE h.state IN ('held','probing') AND (h.task_only=0 OR m.delivery_id IS NOT NULL)", "h.scope=?1", bindings)?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, bool>(8)?,
                r.get::<_, i64>(9)?,
                r.get::<_, i64>(10)?,
                r.get::<_, bool>(11)?,
                r.get::<_, Option<String>>(12)?,
                r.get::<_, Option<String>>(13)?,
                r.get::<_, bool>(14)?,
                r.get::<_, Option<String>>(15)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (
            scope,
            raw_kind,
            retry,
            probe_command,
            raw_state,
            since,
            next_probe,
            attempts,
            unknown,
            updated,
            seq,
            probe_active,
            source,
            delivery,
            task_probe,
            task_hold_wait,
        ) = row.map_err(sql_error!())?;
        let state = match raw_state.as_str() {
            "held" => eliot_core::ProviderHoldState::Held,
            "probing" => eliot_core::ProviderHoldState::Probing,
            _ => {
                return Err(crate::Error::new(
                    ErrorCode::Corrupt,
                    "invalid provider hold state",
                ));
            }
        };
        let kind = match raw_kind.as_str() {
            "rate_limit" => eliot_core::ProviderRestrictionKind::RateLimit,
            "quota" => eliot_core::ProviderRestrictionKind::Quota,
            "auth" => eliot_core::ProviderRestrictionKind::Auth,
            "model_removed" => eliot_core::ProviderRestrictionKind::ModelRemoved,
            "model_mismatch" => eliot_core::ProviderRestrictionKind::ModelMismatch,
            "breaker" => eliot_core::ProviderRestrictionKind::Breaker,
            "outage" => eliot_core::ProviderRestrictionKind::Outage,
            _ => {
                return Err(crate::Error::new(
                    ErrorCode::Corrupt,
                    "invalid provider restriction kind",
                ));
            }
        };
        let reset_at = next_probe.or(retry);
        let unattributed = eliot_core::is_unattributed_provider_hold(&scope);
        let needs_owner = unattributed
            || unknown
            || (state == eliot_core::ProviderHoldState::Held
                && (reset_at.is_none()
                    || attempts >= i64::from(eliot_core::MAX_AUTOMATIC_PROVIDER_PROBES)));
        let result = liveness::mover(
            &LivenessObject::Hold {
                state,
                kind,
                since,
                owner_item: needs_owner,
                probe_active,
                reset_at,
            },
            now,
        );
        tally(stats, &result);
        if delivery.is_some() || !needs_owner {
            let source = source
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| {
                    crate::Error::new(ErrorCode::Corrupt, "invalid provider Hold source")
                })?;
            let mut wait = super::provider_holds::hold_owner_wait(&eliot_core::ProviderHold {
                scope: scope.clone(),
                kind,
                source,
                retry_after: retry,
                next_probe_at: next_probe,
                probe_command,
                state,
                updated_at: updated,
                held_since: since,
                automatic_probes: u32::try_from(attempts).unwrap_or_default(),
                probe_outcome_unknown: unknown,
            });
            if let Some(task_hold_wait) = task_hold_wait {
                let retained: eliot_core::api::OwnerWait = serde_json::from_str(&task_hold_wait)
                    .map_err(|_| {
                        crate::Error::new(ErrorCode::Corrupt, "invalid Task provider Hold Envelope")
                    })?;
                wait.owner_action = retained.owner_action;
            }
            if task_probe && !unknown {
                wait.next_step = "Read the result of the in-flight Task probe.".to_owned();
                wait.owner_action = None;
            }
            let mut projected = item(
                OwnerInboxKind::Hold,
                scope,
                json!([delivery, updated, seq, &wait]).to_string(),
                now,
                since,
                &wait.reason,
                None,
                vec![action("inspect", "provider.holds", json!({}))],
            );
            projected.outcome_unknown = unknown;
            apply_owner_wait(db, &mut projected, delivery, wait)?;
            items.push(projected);
        } else if needs_owner {
            let choices = if state == eliot_core::ProviderHoldState::Held && probe_command.is_none()
            {
                vec![action(
                    "clear_hold",
                    "provider.clear_hold",
                    json!({
                        "scope":scope,"corrective_evidence":null,
                        "expected_probe_command":null
                    }),
                )]
            } else {
                vec![action("inspect", "provider.holds", json!({}))]
            };
            let reason = if unattributed {
                "legacy_account_hold_needs_owner_clear_harness_unattributed"
            } else if unknown {
                "provider_probe_outcome_unknown"
            } else if retry.is_none() && next_probe.is_none() {
                "provider_hold_needs_owner_release"
            } else {
                "provider_probe_budget_exhausted"
            };
            let mismatch_reason = source
                .as_deref()
                .and_then(|raw| serde_json::from_str::<eliot_core::ProviderHoldSource>(raw).ok())
                .and_then(|source| source.model_mismatch)
                .map(|mismatch| mismatch.reason());
            let mut projected = item(
                OwnerInboxKind::Hold,
                scope.clone(),
                format!("held:{since}:updated:{updated}:event:{seq}"),
                now,
                since,
                mismatch_reason.as_deref().unwrap_or(reason),
                None,
                choices,
            );
            projected.outcome_unknown = unknown;
            if state == eliot_core::ProviderHoldState::Held && probe_command.is_none() {
                projected.instructions = Some(format!(
                    "Verify the provider restriction for this scope is resolved (rotated credentials, fixed configuration, or restored quota). Then run `swarm provider clear-hold {scope} --corrective-evidence <credentials_updated|configuration_updated|owner_verified>`. Clearing without verified corrective evidence re-holds on the next probe."
                ));
            }
            items.push(projected);
        } else if let Mover::Stuck { reason } = result {
            let inspect = action("inspect", "provider.holds", json!({}));
            items.push(item(
                OwnerInboxKind::Stuck,
                format!("hold:{scope}"),
                format!("held:{since}:updated:{updated}:event:{seq}"),
                now,
                since,
                reason,
                None,
                vec![inspect],
            ));
        }
    }
    Ok(())
}

/// An unknown artifact fences deletion of its ended maintenance probe.
/// Surface each blocker with the exact Owner reconcile command; recovery
/// never settles the uncertain effect itself.
fn project_probe_recovery_artifacts(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT art.id, art.agent, art.generation,
                json_extract(art.body, '$.kind'),
                json_extract(art.body, '$.created_at'),
                a.updated_at
         FROM artifacts art INDEXED BY artifacts_unknown_agent
         JOIN agents a ON a.id = art.agent
         WHERE json_extract(art.body, '$.state') = 'unknown'
           AND a.chat = 1 AND a.parent IS NULL AND a.observe_only = 0 AND a.project = ''
           AND a.state IN ('stopped', 'failed', 'lost')
           AND json_extract(a.profile_snapshot, '$._provider_probe') = 1",
        "art.id = ?1",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<i64>>(4)?,
                row.get::<_, i64>(5)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (artifact_id, agent, generation, kind, created_at, since) =
            row.map_err(sql_error!())?;
        let native_session = kind.as_deref() == Some("native_session");
        let reconcile = if native_session {
            action(
                "reconcile",
                "artifact.reconcile",
                json!({"artifact": artifact_id.clone(), "release_custody": Value::Null}),
            )
        } else {
            action(
                "reconcile",
                "artifact.reconcile",
                json!({"artifact": artifact_id.clone()}),
            )
        };
        let inspect_agent = action(
            "inspect_agent",
            "agent.get",
            json!({"id": format!("a{agent}")}),
        );
        let choices = vec![reconcile.clone(), inspect_agent];
        let mut projected = item(
            OwnerInboxKind::Stuck,
            format!("artifact:{artifact_id}"),
            format!("a{agent}:g{generation}:unknown"),
            now,
            created_at.unwrap_or(since),
            PROBE_RECOVERY_NEEDS_OWNER,
            Some(reconcile),
            choices,
        );
        projected.outcome_unknown = true;
        let agent_id = format!("a{agent}");
        projected.detail = Some(format!(
            "Ended provider probe {agent_id} keeps unknown artifact {artifact_id}; deletion stays fenced until the Owner reconciles it."
        ));
        projected.instructions = Some(if native_session {
            format!(
                "The probe session cannot be re-read. Take responsibility with `swarm artifact reconcile {artifact_id} --release-custody \"<reason>\"`, then restart the daemon so probe recovery deletes {agent_id}."
            )
        } else {
            format!(
                "Re-read the retained path with `swarm artifact reconcile {artifact_id}`, then restart the daemon so probe recovery deletes {agent_id}."
            )
        });
        tally(
            stats,
            &Mover::Asked {
                reason: PROBE_RECOVERY_NEEDS_OWNER,
                item: OwnerInboxKind::Stuck,
            },
        );
        items.push(projected);
    }
    Ok(())
}

pub(super) fn project_harness_auth(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    _liveness: &mut SwarmLiveness,
    keys: &[&dyn rusqlite::ToSql],
) -> eliot_core::Result<()> {
    let mut statement = db.prepare_cached(if keys.is_empty() {
        "SELECT harness, revision, phase, first_seen, signed_out, recovered FROM harness_auth WHERE resolved=0"
    } else {
        "SELECT harness, revision, phase, first_seen, signed_out, recovered FROM harness_auth WHERE resolved=0 AND harness=?1"
    }).map_err(sql_error!())?;
    let mut rows = statement.query(keys).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let harness: String = row.get(0).map_err(sql_error!())?;
        let revision: String = row.get(1).map_err(sql_error!())?;
        let phase: String = row.get(2).map_err(sql_error!())?;
        let first_seen: i64 = row.get(3).map_err(sql_error!())?;
        let signed_out: bool = row.get(4).map_err(sql_error!())?;
        let recovered: bool = row.get(5).map_err(sql_error!())?;
        let detail = match phase.as_str() {
            "open" => "The sign-in window is open. Complete sign-in with the vendor.",
            "queued" if recovered => "A sign-in claim expired. Swarm queued it again.",
            "queued" => "Swarm is waiting for the interactive desktop to handle sign-in.",
            "claimed" => "Swarm is waiting for the desktop to confirm the sign-in window.",
            "unknown" => {
                "Swarm could not confirm whether the sign-in window opened. Complete sign-in with the vendor to clear this item."
            }
            "closed" if recovered => "The previous sign-in console process exited.",
            "closed" => "The sign-in window closed. Swarm is checking the vendor sign-in status.",
            "failed" => "The desktop could not open the vendor sign-in window.",
            _ => "This installation has no supported interactive vendor sign-in command.",
        };
        let choices = (!matches!(phase.as_str(), "unsupported" | "unknown"))
            .then(|| OwnerAction {
                choice: "sign_in".to_owned(),
                method: "auth.login".to_owned(),
                args: json!({"harness": harness, "revision": revision}),
                confirmation: None,
            })
            .into_iter()
            .collect();
        items.push(OwnerInboxItem {
            kind: OwnerInboxKind::HarnessAuth,
            subject: harness,
            revision,
            age_ms: now.saturating_sub(first_seen),
            reason: if phase == "unknown" {
                "auth_attempt_unknown"
            } else if signed_out {
                "auth_required"
            } else {
                "auth_requested"
            }
            .to_owned(),
            detail: Some(detail.to_owned()),
            recommended: None,
            choices,
            instructions: None,
            envelope: None,
            wait: None,
            group: None,
            blocks_work: false,
            outcome_unknown: phase == "unknown",
            audit_history: None,
        });
    }
    Ok(())
}

/// One confirmed failure per blocked harness. A pending newer check keeps
/// the last confirmed failure visible until a pass restores routing.
fn project_harness_checks(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT h.harness,
                COALESCE(f.checked_version, h.checked_version),
                COALESCE(f.checked_at, h.checked_at),
                COALESCE(f.check_profile, h.check_profile, ''),
                COALESCE(f.failure_step, h.failure_step),
                COALESCE(f.failure_error, h.failure_error)
         FROM harness_checks h
         LEFT JOIN harness_check_history f
           ON h.outcome <> 'failed' AND f.harness=h.harness AND f.version_key=(
               SELECT old.version_key FROM harness_check_history old
               WHERE old.harness=h.harness AND old.outcome='failed'
               ORDER BY old.checked_at DESC, old.version_key LIMIT 1
           )
         WHERE h.automatic_blocked=1 AND (h.outcome='failed' OR f.version_key IS NOT NULL)",
        "('harness:' || h.harness)=?1",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (harness, checked, checked_at, profile, step, error) = row.map_err(sql_error!())?;
        tally(
            stats,
            &Mover::Asked {
                reason: "harness_check_failed",
                item: OwnerInboxKind::HarnessCheck,
            },
        );
        items.push(item(
            OwnerInboxKind::HarnessCheck,
            format!("harness:{harness}"),
            format!("checked:{checked}:profile:{profile}:step:{step}"),
            now,
            checked_at,
            &format!("harness {harness} {checked} self-check failed at {step}: {error}"),
            None,
            Vec::new(),
        ));
    }
    Ok(())
}

/// A failed Owner-requested Resume still needs a decision after the Agent
/// stops. Only the newest non-cancelled Resume can open that decision.
fn project_resume_failures(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT a.id,a.generation,c.id,c.updated_at,
             a.state <> 'stopped' AND length(trim(a.native_scope)) > 0
               AND length(trim(a.native_ref)) > 0 AND a.active_turn IS NULL
               AND NOT EXISTS (SELECT 1 FROM commands start WHERE start.target=a.id
                   AND (start.generation=a.generation OR start.expected_generation=a.generation)
                   AND start.verb IN ('launch','resume')
                   AND start.state IN ('accepted','queued','dispatched'))
               AND NOT EXISTS (SELECT 1 FROM processes p WHERE p.owner IN
                 ('agent:a'||a.id||'#'||a.generation,'workspace:a'||a.id||'#'||a.generation)
                 AND p.state IN ('running','unknown'))
         FROM commands c INDEXED BY owner_inbox_resume_tip
         CROSS JOIN agents a ON a.id=c.target AND a.generation=c.generation
         WHERE c.verb='resume' AND c.principal='owner' AND c.state<>'cancelled'
           AND c.state IN ('failed','rejected')
           AND a.state IN ('stopped','failed','lost') AND a.archived=0 AND a.observe_only=0
           AND json_type(a.profile_snapshot,'$._harness_check') IS NULL
           AND NOT EXISTS (SELECT 1 FROM agent_successors s
               WHERE s.agent=a.id AND s.generation=a.generation)
           AND NOT EXISTS (SELECT 1 FROM commands stop WHERE stop.target=a.id
               AND stop.generation=a.generation AND stop.verb='stop' AND stop.principal='owner'
               AND stop.state='applied' AND stop.created_at > c.updated_at
               AND json_extract(stop.outcome,'$.process_custody_exit_proven') = 1
               AND json_extract(stop.outcome,'$.native_source_drain_proven') = 1)
           AND c.id=(SELECT newest.id FROM commands newest INDEXED BY owner_inbox_resume_tip
             WHERE newest.target=a.id AND newest.generation=a.generation
               AND newest.verb='resume' AND newest.principal='owner' AND newest.state<>'cancelled'
             ORDER BY newest.created_at DESC,newest.rowid DESC LIMIT 1)",
        "a.id=?1",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, Option<bool>>(4)?.unwrap_or(false),
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (agent, generation, id, since, resume_safe) = row.map_err(sql_error!())?;
        let command = super::load_command(db, &id)?.ok_or_else(|| {
            crate::Error::new(
                ErrorCode::SourceIntegrity,
                "retained Resume failure disappeared",
            )
        })?;
        let failure = eliot_core::api::AgentResumeFailure::from_command(&command)?;
        let subject = format!("a{agent}");
        let workspace_wait = db
            .query_row(
                "SELECT delivery_id, text FROM messages WHERE recipient=0 AND thread=?1
                 AND owner_wait_closed_at IS NULL",
                [format!("workspace-resume:{subject}")],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let instructions = resume_failure_instructions(db, agent, &subject, generation, &command)?;
        let recommended = (workspace_wait.is_none()
            && instructions.is_none()
            && resume_safe
            && crate::unknown_start_command(db, agent)?.is_none())
        .then(|| {
            action(
                "resume",
                "command.submit",
                json!({
                    "verb":"resume","target":subject,"expected_generation":generation,"args":{}
                }),
            )
        });
        let choices = recommended
            .iter()
            .cloned()
            .chain([
                action("inspect_agent", "agent.get", json!({"id":subject})),
                action("inspect_command", "command.get", json!({"id":id})),
            ])
            .collect();
        let seq = agent_inbox_revision_seq(db, agent, generation)?;
        let mut projected = item(
            OwnerInboxKind::Agent,
            subject,
            format!("g{generation}:resume:{id}:event:{seq}"),
            now,
            since,
            "resume_failed",
            recommended,
            choices,
        );
        projected.blocks_work = true;
        projected.instructions = instructions;
        projected.detail = Some(match failure.detail {
            Some(detail) => format!(
                "Resume generation {generation} failed: {} — {detail}",
                failure.reason
            ),
            None => format!("Resume generation {generation} failed: {}", failure.reason),
        });
        if let Some((delivery, body)) = workspace_wait {
            let wait = serde_json::from_str(&body).map_err(|_| {
                eliot_core::Error::new(
                    ErrorCode::SourceIntegrity,
                    "invalid workspace owner Envelope",
                )
            })?;
            apply_owner_wait(db, &mut projected, Some(delivery), wait)?;
        }
        tally(
            stats,
            &Mover::Asked {
                reason: "resume_failed",
                item: OwnerInboxKind::Agent,
            },
        );
        items.push(projected);
    }
    Ok(())
}

fn resume_failure_instructions(
    db: &Connection,
    agent: i64,
    subject: &str,
    generation: i64,
    command: &eliot_core::Command,
) -> eliot_core::Result<Option<String>> {
    let Some(outcome) = command.outcome.as_ref() else {
        return Ok(None);
    };
    let code = outcome["code"].as_str().unwrap_or_default();
    let message = outcome["message"].as_str().unwrap_or_default();
    let location = outcome["where"].as_str().unwrap_or_default();
    let retry = format!("swarm resume {subject}");
    let instructions = match (code, location, message) {
        ("model_catalogue_changed", _, _)
        | (
            _,
            "plugin.codex.route.model_catalog_json",
            "Codex model_catalog_json overrides the frozen route's catalogue source",
        ) => {
            // Historical refusals are still visible until the Owner retries.
            return Ok(None);
        }
        (_, "plugin.codex.route.model_catalog_json", _) => format!(
            "In the retained Codex store, set model_catalog_json to a readable absolute catalogue file or remove the setting to use the provider catalogue. Then run {retry}."
        ),
        (
            _,
            "store.dispatch.workspace_gate",
            "registered workspace branch differs from the requested branch",
        ) => {
            let Some(workspace) = crate::workspace::load_workspace(db, agent)? else {
                return Ok(None);
            };
            format!(
                "Run {retry} to check current Git evidence. If the change is unattributed, run git switch --no-guess -- REGISTERED_BRANCH in the retained checkout, using '{}' as REGISTERED_BRANCH. If Git refuses, save your work before retrying the switch. Do not discard changes.",
                workspace.requested_branch
            )
        }
        (
            _,
            "store.dispatch.workspace_gate",
            "workspace registration is duplicate, locked, prunable, or incomplete",
        ) => format!(
            "Run git worktree list --porcelain in the registered repository. For a locked checkout, use git worktree unlock PATH on the retained worktree. For broken registration after a move, use git worktree repair PATH. Verify one valid entry before running {retry}."
        ),
        (_, "router.dispatch.prepare_artifact_root", "artifact ledger is full") => format!(
            "Run swarm cleanup plan --scope all and review the candidates. Once capacity is available, run {retry}."
        ),
        ("resume_model_unbound" | "resume_effort_unverified", _, _) => format!(
            "Run swarm switch {subject} --generation {generation} --profile PROFILE with an eligible profile that names a supported model and effort."
        ),
        ("native_readback", _, message)
            if message
                .contains("newest native turn does not match the exact retained terminal turn")
                || message.starts_with("Codex resume preflight failed before thread/resume dispatch: thread not loaded:")
                || message.contains("cannot prove the retained session ran no native turns") =>
        {
            format!(
                "Run swarm why {subject} and resolve any unknown work shown in swarm inbox. If {retry} still refuses on native history, run swarm switch {subject} --generation {generation} to continue from the retained worktree."
            )
        }
        _ => return Ok(None),
    };
    Ok(Some(instructions))
}

fn project_agents(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let sql = format!(
        "SELECT a.id,a.generation,a.state,a.updated_at,a.active_turn,
                CASE WHEN a.state IN ('created','starting') THEN EXISTS(SELECT 1 FROM commands c
                  WHERE c.target=a.id AND (c.generation=a.generation OR c.expected_generation=a.generation)
                  AND c.verb IN ('launch','resume') AND c.state IN ('accepted','queued','dispatched')) ELSE 0 END,
                EXISTS(SELECT 1 FROM processes p WHERE p.owner IN (
                  'agent:a'||a.id||'#'||a.generation,'workspace:a'||a.id||'#'||a.generation) AND p.state='running'),
                EXISTS(SELECT 1 FROM pending_requests r WHERE r.agent=a.id
                  AND r.generation=a.generation AND r.state='pending'),
                EXISTS(SELECT 1 FROM turns t WHERE t.agent=a.id AND t.generation=a.generation
                  AND t.turn_id=a.active_turn AND t.state='running'),
                EXISTS(SELECT 1 FROM source_state s WHERE s.agent=a.id AND s.generation=a.generation
                  AND s.state='open' AND s.health IN ('ok','slow')
                  AND s.source NOT IN ('daemon','os','git','workspace_process')),
                CASE WHEN a.state IN ('busy','waiting') AND a.active_turn IS NULL THEN EXISTS(
                  SELECT 1 FROM turns t WHERE t.agent=a.id AND t.generation=a.generation
                  AND t.state IN ('running','unknown')) ELSE 0 END,
                CASE WHEN a.state IN ('busy','waiting') AND a.active_turn IS NULL THEN EXISTS(
                  SELECT 1 FROM commands c WHERE c.target=a.id
                  AND (c.generation=a.generation OR c.expected_generation=a.generation)
                  AND c.state IN ('accepted','queued','dispatched','unknown')
                  AND NOT {UNDISPATCHED_SWARM_NOTE_SQL}) ELSE 0 END,
                CASE WHEN a.state IN ('busy','waiting') AND a.active_turn IS NULL THEN EXISTS(
                  SELECT 1 FROM processes p WHERE p.owner='agent:a'||a.id||'#'||a.generation
                    AND p.role='plugin' AND p.state='running') ELSE 0 END,
                aw.expires_at,aw.created_at,json_extract(aw.condition,'$.kind'),
                json_extract(aw.condition,'$.seconds')
         FROM agents a
         LEFT JOIN agent_wakes aw INDEXED BY agent_wakes_one_open_per_generation
            ON aw.agent=a.id AND aw.generation=a.generation
            AND aw.state IN ('waiting','satisfied','delivery_pending')
            AND aw.state='waiting' AND EXISTS(
                SELECT 1 FROM turns wt
                WHERE wt.agent=aw.agent AND wt.generation=aw.generation AND wt.turn_id=aw.turn_id
                  AND (
                    (a.state='idle' AND wt.state='completed'
                      AND (a.active_turn IS NULL OR a.active_turn=aw.turn_id))
                    OR (a.state='waiting' AND a.active_turn=aw.turn_id AND wt.state='running'
                      AND (EXISTS(SELECT 1 FROM processes wp WHERE wp.owner IN (
                             'agent:a'||a.id||'#'||a.generation,'workspace:a'||a.id||'#'||a.generation)
                             AND wp.state='running')
                        OR EXISTS(SELECT 1 FROM source_state ws WHERE ws.agent=a.id
                             AND ws.generation=a.generation AND ws.state='open' AND ws.health IN ('ok','slow')
                             AND ws.source NOT IN ('daemon','os','git','workspace_process'))))
                  ))
         WHERE a.observe_only=0 AND a.archived=0
           AND a.state IN ('created','starting','idle','busy','waiting','unknown')
           AND json_type(a.profile_snapshot, '$._harness_check') IS NULL"
    );
    let mut stmt = projection_query(db, &sql, "a.id=?1", bindings)?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, bool>(5)?,
                r.get::<_, bool>(6)?,
                r.get::<_, bool>(7)?,
                r.get::<_, bool>(8)?,
                r.get::<_, bool>(9)?,
                r.get::<_, bool>(10)?,
                r.get::<_, bool>(11)?,
                r.get::<_, bool>(12)?,
                r.get::<_, Option<i64>>(13)?,
                r.get::<_, Option<i64>>(14)?,
                r.get::<_, Option<String>>(15)?,
                r.get::<_, Option<i64>>(16)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (
            id,
            generation,
            raw_state,
            since,
            active_turn,
            launch_queued,
            process_running,
            has_request,
            observed_turn,
            source_open,
            unsettled_turn,
            unsettled_command,
            owned_plugin_running,
            wake_expires_at,
            wake_created_at,
            wake_kind,
            wake_seconds,
        ) = row.map_err(sql_error!())?;
        let state = crate::parse_enum(&raw_state, "Agent state")?;
        let result = liveness::mover(
            &LivenessObject::Agent {
                state,
                since,
                owner_item: has_request,
                launch_queued: launch_queued
                    || (state == eliot_core::AgentState::Starting && process_running),
                active_turn: observed_turn && (source_open || process_running),
                wait_evidence: agent_wait_evidence(
                    wake_expires_at,
                    wake_created_at,
                    wake_kind.as_deref(),
                    wake_seconds,
                    now,
                ),
            },
            now,
        );
        tally(stats, &result);
        if let Mover::Stuck { reason } = result {
            let event_seq = agent_inbox_revision_seq(db, id, generation)?;
            let stop_safe = matches!(
                state,
                eliot_core::AgentState::Busy | eliot_core::AgentState::Waiting
            ) && active_turn.is_none()
                && !has_request
                && !unsettled_turn
                && !unsettled_command
                && source_open
                && owned_plugin_running;
            let mut choices = Vec::new();
            let recommended = if stop_safe {
                let stop = action(
                    "stop",
                    "command.submit",
                    json!({
                        "verb":"stop",
                        "target":format!("a{id}"),
                        "expected_generation":generation,
                        "args":{}
                    }),
                );
                choices.push(stop.clone());
                Some(stop)
            } else {
                None
            };
            let inspect = action("inspect", "agent.get", json!({"id":format!("a{id}")}));
            choices.push(inspect);
            items.push(item(
                OwnerInboxKind::Stuck,
                format!("a{id}:g{generation}"),
                format!("state:{raw_state}:updated:{since}:event:{event_seq}"),
                now,
                since,
                reason,
                recommended,
                choices,
            ));
        }
    }
    Ok(())
}

// Only actionable Agent items carry this revision. Read it in the same
// snapshot after classifying liveness so healthy rows never seek history.
fn agent_inbox_revision_seq(
    db: &Connection,
    agent: i64,
    generation: i64,
) -> eliot_core::Result<i64> {
    db.prepare_cached(
        "SELECT COALESCE(MAX(seq),0) FROM events INDEXED BY events_agent
         WHERE agent=?1 AND generation=?2",
    )
    .map_err(sql_error!())?
    .query_row([agent, generation], |row| row.get(0))
    .map_err(sql_error!())
}

fn agent_wait_evidence(
    expires_at: Option<i64>,
    created_at: Option<i64>,
    kind: Option<&str>,
    seconds: Option<i64>,
    now: i64,
) -> Option<AgentWaitEvidence> {
    if expires_at? <= now {
        return None;
    }
    match kind? {
        "seconds" => {
            let wait_ms = u64::try_from(seconds?)
                .ok()?
                .checked_mul(1_000)
                .and_then(|millis| i64::try_from(millis).ok())?;
            let due_at = created_at?.checked_add(wait_ms)?;
            (due_at > now).then_some(AgentWaitEvidence::Timer)
        }
        "file_appears" | "process_exit" | "argv_exit0" | "child_completion" => {
            Some(AgentWaitEvidence::SelfWake)
        }
        _ => None,
    }
}

fn project_goals(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let deferral_limit_reason = crate::goals::COMPLETION_DEFERRAL_LIMIT_REASON;
    let sql = format!("SELECT g.agent,g.mode,g.generation,g.revision,json_extract(g.state,'$.status'),g.updated_at,
       a.generation=g.generation AND a.state IN ('idle','busy','waiting')
         AND NOT EXISTS(SELECT 1 FROM goal_markers m WHERE m.agent=g.agent AND m.mode=g.mode
            AND m.generation=g.generation AND m.revision=g.revision AND m.state='unknown'),
       EXISTS(SELECT 1 FROM goal_markers m WHERE m.agent=g.agent AND m.mode=g.mode AND m.generation=g.generation AND m.revision=g.revision AND m.state='running'),
       a.state IN ('busy','waiting') AND a.generation=g.generation AND EXISTS(
         SELECT 1 FROM turns t WHERE t.agent=a.id AND t.generation=a.generation
           AND t.turn_id=a.active_turn AND t.state='running'
       ) AND (
         EXISTS(SELECT 1 FROM source_state s WHERE s.agent=a.id AND s.generation=a.generation
           AND s.state='open' AND s.health IN ('ok','slow')
           AND s.source NOT IN ('daemon','os','git','workspace_process'))
         OR EXISTS(SELECT 1 FROM processes p WHERE p.owner IN (
           'agent:a'||a.id||'#'||a.generation,'workspace:a'||a.id||'#'||a.generation)
           AND p.state='running')
       ),
       COALESCE((SELECT MAX(e.seq) FROM events e WHERE e.agent=g.agent AND e.generation=g.generation AND e.kind='goal.changed'),0),
       json_extract(g.state,'$.cadence_anchor_ms') + json_extract(g.definition,'$.cadence_ms')
           * (COALESCE(json_extract(g.state,'$.last_committed_slot'),0) + 1),
       COALESCE(json_extract(g.state,'$.paused_reason') = '{deferral_limit_reason}',0),
       EXISTS(SELECT 1 FROM goal_markers m WHERE m.agent=g.agent AND m.mode=g.mode
            AND m.generation=g.generation AND m.revision=g.revision AND m.state='unknown'),
       json_extract(g.state,'$.audit_history'),
       COALESCE(json_extract(g.state,'$.audit_cycle.blocked_reason'),
                json_extract(g.state,'$.audit_retry_reason'))
       FROM goals g JOIN agents a ON a.id=g.agent WHERE (json_extract(g.state,'$.status') IN ('active','blocked')
         OR (json_extract(g.state,'$.status') = 'paused'
             AND json_extract(g.state,'$.paused_reason') = '{deferral_limit_reason}'))
         AND ((a.archived=0 AND a.generation=g.generation
                 AND a.state NOT IN ('stopped','lost','failed')
                 AND NOT EXISTS(SELECT 1 FROM agent_successors s
                   WHERE s.agent=g.agent AND s.generation=g.generation))
              OR EXISTS(SELECT 1 FROM goal_markers m WHERE m.agent=g.agent AND m.mode=g.mode
                   AND m.generation=g.generation AND m.revision=g.revision AND m.state='unknown'))");
    let mut stmt = projection_query(db, &sql, "g.agent=?1 AND g.mode=?2", bindings)?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, bool>(6)?,
                r.get::<_, bool>(7)?,
                r.get::<_, bool>(8)?,
                r.get::<_, i64>(9)?,
                r.get::<_, Option<i64>>(10)?,
                r.get::<_, bool>(11)?,
                r.get::<_, bool>(12)?,
                r.get::<_, Option<String>>(13)?,
                r.get::<_, Option<String>>(14)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (
            agent,
            raw_mode,
            generation,
            revision,
            raw_state,
            since,
            reconciler_active,
            round_active,
            turn_active,
            event_seq,
            timer_due,
            deferral_paused,
            unknown,
            raw_audit_history,
            audit_reason,
        ) = row.map_err(sql_error!())?;
        let audit_history = raw_audit_history
            .as_deref()
            .map(serde_json::from_str::<Vec<eliot_core::api::GoalAuditHistoryEntry>>)
            .transpose()
            .map_err(|_| crate::Error::new(ErrorCode::Corrupt, "invalid Goal audit history"))?
            .unwrap_or_default();
        if audit_history.len() > 8 {
            return Err(crate::Error::new(
                ErrorCode::Corrupt,
                "Goal audit history exceeds its retained bound",
            ));
        }
        let state = match raw_state.as_str() {
            "active" => GoalStatus::Active,
            "blocked" => GoalStatus::Blocked,
            "paused" => GoalStatus::Paused,
            "cleared" => GoalStatus::Cleared,
            "completed" => GoalStatus::Completed,
            _ => return Err(crate::Error::new(ErrorCode::Corrupt, "invalid goal status")),
        };
        let status = match state {
            GoalStatus::Active | GoalStatus::Blocked | GoalStatus::Paused => state,
            GoalStatus::Cleared | GoalStatus::Completed => continue,
        };
        let result = liveness::mover(
            &LivenessObject::Goal {
                state: status,
                since,
                owner_item: status == GoalStatus::Blocked || deferral_paused || unknown,
                round_active: round_active
                    || (!turn_active && reconciler_active && timer_due.is_none()),
                turn_active: turn_active && reconciler_active,
                timer_due: timer_due.filter(|_| reconciler_active),
            },
            now,
        );
        tally(stats, &result);
        let mode = match raw_mode.as_str() {
            "eliot" => GoalMode::Eliot,
            "native" => GoalMode::Native,
            _ => return Err(crate::Error::new(ErrorCode::Corrupt, "invalid goal mode")),
        };
        let subject = format!("a{agent}:{}", mode_name(mode));
        if status == GoalStatus::Blocked || deferral_paused || unknown {
            let reason = if unknown {
                "goal_round_outcome_unknown"
            } else if deferral_paused {
                deferral_limit_reason
            } else {
                audit_reason.as_deref().unwrap_or("goal_blocked")
            };
            let clear = action(
                "clear",
                "goal.clear",
                json!({"agent":format!("a{agent}"),"mode":mode_name(mode)}),
            );
            let mut projected = item(
                OwnerInboxKind::BlockedGoal,
                subject,
                format!(
                    "g{generation}:goal:{revision}:event:{event_seq}:audit:{}",
                    eliot_core::api::inference::sha256_hex(
                        serde_json::to_string(&audit_history)
                            .map_err(|_| crate::Error::new(
                                ErrorCode::Internal,
                                "serialize Goal audit history"
                            ))?
                            .as_bytes()
                    )
                ),
                now,
                since,
                reason,
                None,
                vec![clear],
            );
            projected.outcome_unknown = unknown;
            projected.audit_history = (!audit_history.is_empty()).then_some(audit_history);
            items.push(projected);
        } else if let Mover::Stuck { reason } = result {
            let inspect = action(
                "inspect",
                "goal.get",
                json!({"agent":format!("a{agent}"),"mode":mode_name(mode)}),
            );
            let round = crate::goals::stuck_goal_round_args(db, agent, mode_name(mode), now)?
                .map(|args| action("round", "goal.round", args));
            let (recommended, choices) = if let Some(round) = round {
                (Some(round.clone()), vec![round, inspect])
            } else {
                (None, vec![inspect])
            };
            items.push(item(
                OwnerInboxKind::Stuck,
                format!("goal:{subject}"),
                format!("g{generation}:goal:{revision}:event:{event_seq}"),
                now,
                since,
                reason,
                recommended,
                choices,
            ));
        }
    }
    Ok(())
}
fn mode_name(mode: GoalMode) -> &'static str {
    match mode {
        GoalMode::Eliot => "eliot",
        GoalMode::Native => "native",
    }
}

fn project_launch_intents(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT q.id,w.created_at,w.result,q.route
         FROM launch_intents q JOIN writes w ON w.id=q.id WHERE 1",
        "q.id=?1",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (id, since, raw_view, route) = row.map_err(sql_error!())?;
        let view: LaunchIntentView = serde_json::from_str(&raw_view).map_err(|e| {
            crate::Error::new(
                ErrorCode::Corrupt,
                format!("invalid launch intent result: {e}"),
            )
        })?;
        let command_active = view.command_id.is_some();
        let owner_linked = view.reason.as_ref().is_some_and(|reason| {
            matches!(
                reason.changed_by.as_str(),
                "owner" | "owner_or_delegated_manager"
            )
        });
        let result = liveness::mover(
            &LivenessObject::LaunchIntent {
                state: view.state.clone(),
                since,
                command_active: command_active || view.state == LaunchIntentState::Queued,
                owner_item: owner_linked,
            },
            now,
        );
        tally(stats, &result);
        if owner_linked {
            let read = action("inspect", "launch.intent.get", json!({"id":id}));
            items.push(item(
                OwnerInboxKind::LaunchQueue,
                format!("launch:{id}"),
                format!("{since}:{raw_view}:{route:?}"),
                now,
                since,
                "launch_queue_waits_for_owner_change",
                None,
                vec![read],
            ));
        } else if matches!(result, Mover::Stuck { .. }) {
            let reason = match result {
                Mover::Stuck { reason } => reason,
                _ => unreachable!(),
            };
            let inspect = action("inspect", "launch.intent.get", json!({"id":id}));
            items.push(item(
                OwnerInboxKind::Stuck,
                format!("launch:{id}"),
                format!("{since}:{raw_view}:{route:?}"),
                now,
                since,
                reason,
                None,
                vec![inspect],
            ));
        }
    }
    Ok(())
}

fn task_wait_label(value: &impl serde::Serialize) -> Option<String> {
    serde_json::to_value(value)
        .ok()?
        .as_str()
        .map(str::to_owned)
}

fn project_task_owner_waits(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    exact: Option<&str>,
) -> eliot_core::Result<()> {
    let mut after = None;
    loop {
        let limit = if exact.is_some() {
            1
        } else {
            TASK_OWNER_WAIT_PAGE_SIZE
        };
        let rows =
            super::task_attempts::owner_inbox_task_waits(db, after.as_deref(), exact, limit)?;
        let full = rows.len() == limit;
        after = rows.last().map(|row| row.task_id.clone());
        for row in rows {
            items.push(project_task_owner_wait(db, now, row)?);
        }
        if exact.is_some() || !full {
            return Ok(());
        }
    }
}

fn project_task_owner_wait(
    db: &Connection,
    now: i64,
    row: super::task_attempts::TaskOwnerWaitRow,
) -> eliot_core::Result<OwnerInboxItem> {
    use super::coordination::{owner_wait_delivery_on, owner_wait_envelope_on};
    use eliot_core::api::TaskStatus;

    let kind = row.intent_kind.as_ref().and_then(task_wait_label);
    let state = row.dispatch_state.as_ref().and_then(task_wait_label);
    let outcome_unknown =
        state.as_deref() == Some("unknown") || row.cloud_orphan_delivery_id.is_some();
    let (mut wait, delivery, since) = if let Some(id) = &row.cloud_orphan_delivery_id {
        let wait = owner_wait_envelope_on(db, id.clone())?.wait;
        (
            wait,
            Some(id.clone()),
            row.cloud_orphan_admitted_at_ms.unwrap_or(row.changed_at_ms),
        )
    } else if let Some(ref current) = row.state_wait {
        let mut wait = if (row.status == TaskStatus::Held && current.reason != "gate:claim")
            || current.hold_probe_active
        {
            let mut wait = super::tasks::task_owner_wait_on(db, &row.task_id, &current.reason)?;
            wait.next_at_ms = current.hold_due_ms.or(wait.next_at_ms);
            wait
        } else if let Some(id) = &current.delivery_id {
            owner_wait_envelope_on(db, id.clone())?.wait
        } else {
            super::tasks::task_owner_wait_on(db, &row.task_id, &current.reason)?
        };
        if current.hold_probe_active {
            wait.next_step = "Read the result of the current provider probe.".to_owned();
            wait.owner_action = None;
        }
        // The retained queued notice is written once on entry; its blocker
        // changes without a new notice, so read the current queue fence.
        if row.status == TaskStatus::Queued
            && wait.reason == "queued"
            && let Some(blocker) =
                super::task_integration::queued_publication_blocker_on(db, &row.task_id)?
        {
            wait.next_step = blocker;
        }
        (wait, current.delivery_id.clone(), current.since_ms)
    } else if let Some(kind) = kind.as_deref() {
        let delivery = if kind == "start" && state.as_deref() == Some("planned") {
            owner_wait_delivery_on(db, &format!("task-workspace:{}", row.task_id))?
        } else {
            None
        };
        let wait = if delivery.is_some() {
            super::task_attempts::task_workspace_owner_wait(row.retry_at_ms)
        } else {
            let blocked = if outcome_unknown {
                "unknown"
            } else {
                "blocked"
            };
            OwnerWait {
                reason: format!("task_{kind}_{blocked}"),
                next_step: row.next_step.clone(),
                next_at_ms: row.retry_at_ms,
                owner_action: row.owner_action.clone(),
            }
        };
        (wait, delivery, row.changed_at_ms)
    } else {
        let reason = row
            .claim_reason
            .as_ref()
            .and_then(task_wait_label)
            .ok_or_else(|| {
                eliot_core::Error::new(
                    ErrorCode::SourceIntegrity,
                    "Invalid Task claim blocker reason",
                )
            })?;
        let delivery = owner_wait_delivery_on(db, &format!("task-claim:{}", row.task_id))?;
        let wait = OwnerWait {
            reason: format!("task_claim_blocked_{reason}"),
            next_step: if row.next_step.is_empty() {
                "Swarm will retry admission when the blocker changes.".to_owned()
            } else {
                row.next_step.clone()
            },
            next_at_ms: row.retry_at_ms,
            owner_action: row.owner_action.clone(),
        };
        (wait, delivery, row.changed_at_ms)
    };

    let mut choices = Vec::new();
    let mut inspect_args = json!({"task_id": row.task_id});
    if matches!(
        wait.reason.as_str(),
        "gate" | "gate:accept_review" | "gate:analysis_verdict"
    ) && let Some(gate) = super::task_attempts::verdict_task_gate_on(db, &row.task_id)?
    {
        let report_gate = matches!(
            gate.subject,
            TaskGateSubject::AcceptReview {
                result: TaskVerdictSubject::Report { .. },
                ..
            }
        );
        if report_gate {
            inspect_args["section"] = json!("result");
            inspect_args["rev"] = json!(gate.rev);
            wait.next_step = "Read the saved report to decide the acceptance Gate.".to_owned();
            wait.owner_action = Some("Approve or reject the saved report.".to_owned());
        }
        if super::tasks::task_infra_custody_open_on(db, &row.task_id)? {
            wait.next_step =
                "Swarm will recheck the Gate after the assigned Runtime drains.".to_owned();
            wait.owner_action = None;
        } else if report_gate {
            append_task_gate_choices(&mut choices, &gate);
        } else {
            choices.push(approve_task_gate(&gate));
        }
    }
    if let Some(gate) = super::task_integration::task_gate_on(db, &row.task_id)?
        && gate.state == eliot_core::api::TaskGateState::Open
        && !choices
            .iter()
            .any(|choice| choice.args["gate_id"].as_str() == Some(&gate.id))
    {
        append_task_gate_choices(&mut choices, &gate);
    }
    if wait.reason == "gate:replace_executor" {
        inspect_args["section"] = json!("detail");
    }
    choices.push(action("inspect", "task.get", inspect_args));
    let mut detail = row.detail;
    let mut executor_gate_id = None;
    let mut executor_can_approve = false;
    if row.status == TaskStatus::Held
        && matches!(wait.reason.as_str(), "gate:claim" | "gate:replace_executor")
        && let Some(gate) = crate::Store::claim_task_gate_on(db, &row.task_id)?
        && gate.state == TaskGateState::Open
    {
        let (route, evidence) = match &gate.subject {
            TaskGateSubject::Claim { route_binding } => {
                (&route_binding.route_id, "Executor claim".to_owned())
            }
            TaskGateSubject::ReplaceExecutor {
                prior_attempt_id,
                reason,
                route_binding,
            } => (
                &route_binding.route_id,
                format!("Executor replacement for {prior_attempt_id} ({reason})"),
            ),
            _ => {
                return Err(crate::Error::new(
                    ErrorCode::SourceIntegrity,
                    "Invalid executor Gate subject",
                ));
            }
        };
        detail = Some(format!("{evidence} on route {route}."));
        executor_can_approve = crate::Store::replacement_gate_can_approve_on(db, &gate)?;
        if executor_can_approve {
            choices.push(action(
                "approve_executor",
                "task.gate.decide",
                json!({"task_id":row.task_id,"expected_rev":gate.rev,"gate_id":gate.id}),
            ));
        }
        choices.push(action("reject_executor", "task.gate.decide", json!({"task_id":row.task_id,"expected_rev":gate.rev,"gate_id":gate.id,"reject":"Declined executor admission."})));
        executor_gate_id = Some(gate.id);
    }
    if let Some(id) = &delivery
        && row.status == TaskStatus::Held
    {
        let recorded = owner_wait_envelope_on(db, id.clone())?.wait;
        if wait.reason == "gate:replace_executor"
            && recorded.reason == super::tasks::TASK_REPLACEMENT_DISK_WAIT
        {
            wait = recorded;
        } else if recorded.reason == wait.reason && wait.next_at_ms.is_none() {
            wait.next_at_ms = recorded.next_at_ms;
        } else if recorded.reason != wait.reason {
            detail = Some(match detail {
                Some(evidence) => format!("{}\n{evidence}", recorded.reason),
                None => recorded.reason,
            });
        }
    }
    if !executor_can_approve && wait.reason == "gate:replace_executor" {
        crate::Store::project_task_replacement_wait_on(db, &row.task_id, &mut wait)?;
    }
    if !row.blocking_ids.is_empty() {
        let evidence = format!("Blocking IDs: {}.", row.blocking_ids.join(", "));
        detail = Some(detail.map_or_else(
            || evidence.clone(),
            |detail| format!("{detail}\n{evidence}"),
        ));
    }
    let mut binding = json!([
        row.project_id,
        row.rev,
        row.status,
        row.transition_key,
        row.attempt_id,
        row.r#gen,
        row.intent_id,
        row.intent_kind,
        row.dispatch_state,
        delivery,
        wait,
        detail,
    ]);
    if let Some(gate_id) = executor_gate_id
        && let Some(values) = binding.as_array_mut()
    {
        values.push(json!(gate_id));
        if !executor_can_approve {
            values.push(json!(false));
        }
    }
    let mut projected = item(
        OwnerInboxKind::TaskWait,
        format!("task:{}", row.task_id),
        binding.to_string(),
        now,
        since,
        &wait.reason,
        None,
        choices,
    );
    projected.detail = detail;
    projected.outcome_unknown = outcome_unknown;
    apply_owner_wait(db, &mut projected, delivery, wait)?;
    Ok(projected)
}

pub(super) fn append_task_gate_choices(
    choices: &mut Vec<OwnerAction>,
    gate: &eliot_core::api::TaskGateView,
) {
    let mut args = json!({
        "task_id": gate.task_id, "expected_rev": gate.rev, "gate_id": gate.id,
    });
    choices.push(action("approve_gate", "task.gate.decide", args.clone()));
    args["reject"] = Value::Null;
    choices.push(action("reject_gate", "task.gate.decide", args));
}

fn approve_task_gate(gate: &eliot_core::api::TaskGateView) -> OwnerAction {
    action(
        "approve_gate",
        "task.gate.decide",
        json!({"task_id":gate.task_id,"expected_rev":gate.rev,"gate_id":gate.id}),
    )
}

fn project_assignment_waits(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(db,
        "SELECT w.timer,w.revision,w.due,w.project,w.reason,t.next_due_at,r.enabled,r.paused_reason,
                p.rule IS NOT NULL,w.route
         FROM assignment_waits w JOIN timers t ON t.principal='owner' AND t.rule=w.timer
             AND t.schedule_revision=w.revision AND t.next_due_at=w.due
         JOIN rule_state r ON r.principal=t.principal AND r.rule=t.rule
         LEFT JOIN paused_assignment_timers p ON p.rule=t.rule WHERE 1",
        "w.timer=?1", bindings)?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, bool>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, bool>(8)?,
                r.get::<_, Option<String>>(9)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (
            timer,
            revision,
            due,
            project,
            raw_reason,
            next_due,
            enabled,
            paused_reason,
            explicitly_paused,
            route,
        ) = row.map_err(sql_error!())?;
        let reason: eliot_core::api::LaunchWaitReason =
            serde_json::from_str(&raw_reason).map_err(|e| {
                crate::Error::new(
                    ErrorCode::Corrupt,
                    format!("invalid assignment wait reason: {e}"),
                )
            })?;
        let owner_linked = matches!(
            reason.changed_by.as_str(),
            "owner" | "owner_or_delegated_manager"
        );
        let active =
            enabled && paused_reason.is_none() && !explicitly_paused && next_due == Some(due);
        let result = liveness::mover(
            &LivenessObject::AssignmentWait {
                since: due,
                due,
                timer_active: active,
                owner_linked,
            },
            now,
        );
        tally(stats, &result);
        if owner_linked {
            let read = action(
                "inspect",
                "launch.queue",
                json!({"project":project,"after":format!("a:{timer}")}),
            );
            items.push(item(
                OwnerInboxKind::LaunchQueue,
                format!("assignment:{timer}"),
                format!("{revision}:{due}:{raw_reason}:{route:?}"),
                now,
                due,
                "assignment_wait_needs_owner_change",
                None,
                vec![read],
            ));
        } else if let Mover::Stuck { reason } = result {
            let inspect = action(
                "inspect",
                "launch.queue",
                json!({"project":project,"after":format!("a:{timer}")}),
            );
            items.push(item(
                OwnerInboxKind::Stuck,
                format!("assignment:{timer}"),
                format!("{revision}:{due}:{raw_reason}:{route:?}"),
                now,
                due,
                reason,
                None,
                vec![inspect],
            ));
        }
    }
    Ok(())
}

fn project_trigger_waits(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    _stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    // Acknowledgement hides this notification. Accepting a new definition
    // closes it in the same transaction that supersedes the held revision.
    let mut statement = projection_query(
        db,
        "SELECT thread, delivery_id, admitted_at FROM messages
         WHERE recipient=0 AND owner_wait_closed_at IS NULL
           AND thread GLOB 'trigger:*' AND read_at IS NULL",
        "thread=?1",
        bindings,
    )?;
    let mut rows = statement.query(bindings).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let envelope =
            super::coordination::owner_wait_envelope_on(db, row.get(1).map_err(sql_error!())?)?;
        let mut entry = item(
            OwnerInboxKind::TriggerWait,
            row.get(0).map_err(sql_error!())?,
            envelope.id.clone(),
            now,
            row.get(2).map_err(sql_error!())?,
            &envelope.wait.reason,
            None,
            Vec::new(),
        );
        entry.envelope = Some(envelope);
        entry.blocks_work = true;
        items.push(entry);
    }
    Ok(())
}

fn project_folder_timer_waits(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    rule: Option<&str>,
) -> eliot_core::Result<()> {
    let mut statement = db
        .prepare_cached(
            "SELECT t.rule,m.delivery_id,m.admitted_at,m.text FROM timers t
         JOIN rule_state r ON r.principal=t.principal AND r.rule=t.rule
         JOIN messages m ON m.recipient=0 AND m.thread='folder-timer:' || t.rule
             AND m.owner_wait_closed_at IS NULL
         LEFT JOIN paused_assignment_timers p ON p.rule=t.rule
         WHERE t.principal='owner' AND r.enabled AND p.rule IS NULL
           AND (?1 IS NULL OR t.rule=?1)",
        )
        .map_err(sql_error!())?;
    let mut rows = statement.query([rule]).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let rule: String = row.get(0).map_err(sql_error!())?;
        let delivery: String = row.get(1).map_err(sql_error!())?;
        let admitted: i64 = row.get(2).map_err(sql_error!())?;
        let raw: String = row.get(3).map_err(sql_error!())?;
        let wait: OwnerWait = serde_json::from_str(&raw).map_err(|_| {
            crate::Error::new(ErrorCode::Corrupt, "Folder timer wait Envelope is invalid")
        })?;
        let mut entry = item(
            OwnerInboxKind::LaunchQueue,
            format!("folder_timer:{rule}"),
            delivery.clone(),
            now,
            admitted,
            &wait.reason,
            None,
            Vec::new(),
        );
        entry.instructions = Some(format!(
            "Review the configured folder timer rule {rule} and its recorded wait."
        ));
        apply_owner_wait(db, &mut entry, Some(delivery), wait)?;
        items.push(entry);
    }
    Ok(())
}

fn project_timers(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(db,
        "SELECT t.principal,t.rule,t.schedule_revision,COALESCE(t.last_key,t.anchor),t.next_due_at,
                COALESCE((SELECT MAX(e.seq) FROM events e
                   WHERE e.kind IN ('rule.fired','rule.skipped','rule.rejected')
                   AND CAST(json_extract(e.data,'$.rule') AS TEXT)=t.rule
                   AND json_extract(e.data,'$.schedule_revision')=t.schedule_revision),0)
         FROM timers t JOIN rule_state r ON r.principal=t.principal AND r.rule=t.rule
         LEFT JOIN paused_assignment_timers p ON t.principal='owner' AND p.rule=t.rule
         WHERE t.next_due_at IS NOT NULL AND r.enabled=1 AND r.paused_reason IS NULL AND p.rule IS NULL", "t.principal=?1 AND t.rule=?2", bindings)?;
    let rows = stmt
        .query_map(bindings, |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, i64>(5)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (principal, rule, revision, anchor, due, event_seq) = row.map_err(sql_error!())?;
        let due = due.ok_or_else(|| {
            crate::Error::new(ErrorCode::Corrupt, "timer query returned a null due time")
        })?;
        let result = liveness::mover(
            &LivenessObject::Timer {
                since: anchor,
                due: Some(due),
                active: true,
            },
            now,
        );
        tally(stats, &result);
        if let Mover::Stuck { reason } = result {
            let subject = format!("{principal}:{rule}");
            let mut overdue = item(
                OwnerInboxKind::Stuck,
                format!("timer:{subject}"),
                format!("timer:{revision}:due:{due}:event:{event_seq}"),
                now,
                due,
                reason,
                None,
                Vec::new(),
            );
            overdue.detail = Some(format!(
                "Timer rule {rule} for {principal} is overdue since {due}."
            ));
            overdue.instructions = Some(format!(
                "Review the configured timer rule {rule} and its firing history."
            ));
            items.push(overdue);
        }
    }
    Ok(())
}

fn tally(stats: &mut SwarmLiveness, result: &Mover) {
    let reason = match result {
        Mover::Moving { .. } => {
            stats.moving += 1;
            return;
        }
        Mover::Asked { .. } => {
            stats.asked += 1;
            return;
        }
        Mover::Parked { reason } => {
            stats.parked += 1;
            *reason
        }
        Mover::Stuck { reason } => {
            stats.stuck += 1;
            *reason
        }
        Mover::Long { reason } => {
            stats.long += 1;
            *reason
        }
    };
    *stats.reasons.entry(reason.to_owned()).or_insert(0) += 1;
}
fn action(choice: &str, method: &str, args: Value) -> OwnerAction {
    OwnerAction {
        choice: choice.to_owned(),
        method: method.to_owned(),
        args,
        confirmation: match (choice, method) {
            ("approve_removal", "task.gate.decide") => {
                Some("Allow Swarm to remove this archived Task Workspace.".to_owned())
            }
            ("cancel_task", "task.cancel") => {
                Some("Cancel this Task and stop its current work.".to_owned())
            }
            _ => None,
        },
    }
}
/// One low-priority item for unknown receipts skipped on archived generations
/// with proven exit: the rows linger without an outcome, so they stay visible
/// instead of silent. Deliberately choiceless and untallied.
fn archived_unknown_item(
    kind: OwnerInboxKind,
    subject: &str,
    reason: &str,
    skipped: &[(String, i64)],
    now: i64,
    instructions: &str,
) -> OwnerInboxItem {
    let mut ids: Vec<&str> = skipped.iter().map(|(id, _)| id.as_str()).collect();
    ids.sort_unstable();
    let since = skipped.iter().map(|(_, since)| *since).min().unwrap_or(now);
    let listed = ids
        .iter()
        .take(ARCHIVED_UNKNOWN_LISTED)
        .copied()
        .collect::<Vec<_>>()
        .join(", ");
    let mut detail = format!(
        "{} retained unknown receipts on archived generations with proven exit: {listed}",
        ids.len()
    );
    if ids.len() > ARCHIVED_UNKNOWN_LISTED {
        detail.push_str(&format!(
            " and {} more",
            ids.len() - ARCHIVED_UNKNOWN_LISTED
        ));
    }
    let mut projected = item(
        kind,
        subject.to_owned(),
        eliot_core::api::inference::sha256_hex(ids.join(",").as_bytes()),
        now,
        since,
        reason,
        None,
        Vec::new(),
    );
    projected.detail = Some(detail);
    projected.instructions = Some(instructions.to_owned());
    projected
}

#[allow(
    clippy::too_many_arguments,
    reason = "The decision item's identity, timestamps, and actions are explicit at each call site"
)]
fn item(
    kind: OwnerInboxKind,
    subject: String,
    subject_revision: String,
    now: i64,
    since: i64,
    reason: &str,
    recommended: Option<OwnerAction>,
    choices: Vec<OwnerAction>,
) -> OwnerInboxItem {
    // The caller supplies a subject revision. Bind every projected choice and
    // recommendation here, including each action's method and arguments.
    let binding = json!([subject_revision, reason, &recommended, &choices]);
    let revision = eliot_core::api::inference::sha256_hex(binding.to_string().as_bytes());
    OwnerInboxItem {
        kind,
        subject,
        revision,
        age_ms: now.saturating_sub(since).max(0),
        reason: reason.to_owned(),
        detail: None,
        recommended,
        choices,
        instructions: None,
        envelope: None,
        wait: None,
        group: None,
        blocks_work: false,
        outcome_unknown: false,
        audit_history: None,
    }
}

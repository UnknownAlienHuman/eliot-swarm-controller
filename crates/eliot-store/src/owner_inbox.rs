//! Read-only owner decision and liveness projections over existing Store rows.

use crate::context::UNDISPATCHED_SWARM_NOTE_SQL;
use crate::tasks::enum_text;
use crate::{TaskDispatchState, TaskIntentKind};
use eliot_core::api::{
    LaunchIntentState, LaunchIntentView, OwnerAction, OwnerInboxItem, OwnerInboxKind, OwnerWait,
    SwarmLiveness, TaskGateState, TaskGateSubject, TaskVerdictSubject,
};
use eliot_core::liveness::{self, LivenessObject, Mover};
use eliot_core::{ErrorCode, GitPathStatus};
use rusqlite::{CachedStatement, Connection, OptionalExtension, ToSql, params};
use serde::Deserialize;
use serde_json::{Value, json};

pub(super) trait OwnerInboxItemSink {
    fn push(&mut self, item: OwnerInboxItem);

    fn push_task_stall(&mut self, item: OwnerInboxItem, _task_id: String) {
        self.push(item);
    }
}

impl OwnerInboxItemSink for Vec<OwnerInboxItem> {
    fn push(&mut self, item: OwnerInboxItem) {
        Vec::push(self, item);
    }
}

pub(crate) const SWITCH_FENCE_NEEDS_OWNER: &str = "switch_checkout_release_needs_owner";
/// An unknown artifact fences an ended provider probe's deletion. The
/// startup recovery attempt already establishes the wait, so the inbox
/// reports it without a second liveness sample.
pub(crate) const PROBE_RECOVERY_NEEDS_OWNER: &str = "provider_probe_artifact_unknown";
pub(crate) const RESTART_CAPACITY_NEEDS_OWNER: &str = "restart_capacity_custody_unproven";
const CLEANUP_WORKTREES_SUBJECT: &str = "automatic-sweep";
const TASK_OWNER_WAIT_PAGE_SIZE: usize = 100;

fn queued_sends_blocked_by(
    db: &Connection,
    agent: i64,
    generation: i64,
    blocker_kind: &str,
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
                blocker.kind == blocker_kind
                    && blocker.id == blocker_id
                    && blocker.state == "unknown"
            })
    {
        return Ok(Vec::new());
    }
    Ok(sends)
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
    pending.detail = Some(format!(
        "Swarm kept {total} working folders to protect your changes. Save or merge the changes to let cleanup continue."
    ));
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
    project_unknown_turns(connection, now, items, &mut liveness, &[])?;
    project_restart_capacity(connection, now, items, &mut liveness, &[])?;
    project_holds(connection, now, items, &mut liveness, &[])?;
    project_harness_checks(connection, now, items, &mut liveness, &[])?;
    project_harness_auth(connection, now, items, &mut liveness, &[])?;
    project_agents(connection, now, items, &mut liveness, &[])?;
    project_resume_failures(connection, now, items, &mut liveness, &[])?;
    project_launch_intents(connection, now, items, &mut liveness, &[])?;
    project_task_owner_waits(connection, now, items, None)?;
    project_checkpoint_custody(connection, now, items, None)?;
    project_trigger_waits(connection, now, items, &mut liveness, &[])?;
    project_task_scoped_waits(connection, now, items, None)?;
    project_supervisor_waits(connection, now, items, None)?;
    project_handoffs(connection, now, items, &mut liveness, &[])?;
    project_cyber_policy_refusals(connection, now, items, &mut liveness, &[])?;
    project_switch_fences(connection, now, items, &mut liveness, &[])?;
    project_work_not_in_git(connection, now, items, &mut liveness, &[])?;
    project_probe_recovery_artifacts(connection, now, items, &mut liveness, &[])?;
    if let Some(item) = cleanup_worktrees_item(connection, now)? {
        items.push(item);
    }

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
        && (subject.starts_with("runtime-journal:")
            || subject.starts_with("runtime-adoption:")
            || subject.starts_with("handoff:agent:")
            || subject.starts_with("disk-reserve:")
            || subject.starts_with("git-integration:")
            || subject.starts_with("git:retention:")
            || super::coordination::is_daemon_incident_subject(subject)
            || subject.starts_with("update-stop:"))
    {
        let mut items = Vec::new();
        project_supervisor_waits(db, now, &mut items, Some(subject))?;
        return Ok(items.pop());
    }
    if kind == OwnerInboxKind::TaskWait {
        if let Some(step) = subject.strip_prefix("checkpoint-custody:") {
            let mut items = Vec::new();
            project_checkpoint_custody(db, now, &mut items, Some(step))?;
            return Ok(items.pop());
        }
        if task_stall_thread(subject) {
            let mut items = Vec::new();
            project_supervisor_waits(db, now, &mut items, Some(subject))?;
            return Ok(items.pop());
        }
        if let Some(task) = subject.strip_prefix("task-control:") {
            return project_task_controls(db, now, task);
        }
        let mut items = Vec::new();
        if let Some(task) = subject.strip_prefix("task:") {
            project_task_owner_waits(db, now, &mut items, Some(task))?;
        } else if let Some((kind, key)) = subject.split_once(':')
            && let Some(task) = super::tasks::task_wait_owner_on(db, kind, key)?
        {
            project_task_scoped_waits(db, now, &mut items, Some((&task, Some(subject))))?;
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
        OwnerInboxKind::CleanupWorktrees => {
            return if subject == CLEANUP_WORKTREES_SUBJECT {
                cleanup_worktrees_item(db, now)
            } else {
                Ok(None)
            };
        }
        OwnerInboxKind::HarnessRequest => (project_requests, subject),
        OwnerInboxKind::UnknownCommand => (project_unknown_commands, subject),
        OwnerInboxKind::UnknownTurn => (project_unknown_turns, subject),
        OwnerInboxKind::Hold => (project_holds, subject),
        OwnerInboxKind::HarnessCheck => (project_harness_checks, subject),
        OwnerInboxKind::HarnessAuth => (project_harness_auth, subject),
        OwnerInboxKind::Agent => (project_resume_failures, subject),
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
            Some(("artifact", id)) if kind == OwnerInboxKind::Stuck => {
                (project_probe_recovery_artifacts, id)
            }
            Some(("restart-capacity", key)) if kind == OwnerInboxKind::Stuck => {
                (project_restart_capacity, key)
            }
            Some(("worktree-removal", scope)) if kind == OwnerInboxKind::Stuck => {
                (project_work_not_in_git, scope)
            }
            Some(("launch", id)) => (project_launch_intents, id),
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
        "work_not_in_git" | "worktree-removal" => {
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
    /// Historical evidence is available on demand, not on each Inbox read.
    pub fn retained_records(&self) -> eliot_core::Result<std::collections::BTreeMap<String, i64>> {
        self.ensure_committed_reads()?;
        let mut stmt = self.connection.prepare_cached(
            "SELECT 'archived_unknown_commands', count(*) FROM commands c JOIN agents a ON a.id=c.target
               WHERE a.archived=1 AND c.state='unknown'
             UNION ALL SELECT 'archived_unknown_turns', count(*) FROM turns t JOIN agents a ON a.id=t.agent
               WHERE a.archived=1 AND a.observe_only=0 AND t.state='unknown'
             UNION ALL SELECT 'worktree_closed_repository_absent', count(*) FROM workspaces w
               WHERE w.phase='removed' AND w.agent IS NOT NULL
                 AND json_extract(w.outcome,'$.result.state')='removed'
                 AND json_extract(w.outcome,'$.result.branch_retained')=0
                 AND json_extract(w.outcome,'$.result.directory_absent_before_remove')=1
                 AND json_extract(w.outcome,'$.result.branch_absent_before_remove') IS NULL
             UNION ALL SELECT 'orphan_scratch', count(*) FROM artifacts
               WHERE scratch IS NOT NULL AND cleanup_state='orphan'
             UNION ALL SELECT 'retained_runtime_journals', count(*) FROM messages
               WHERE recipient=0 AND owner_wait_closed_at IS NULL AND thread GLOB 'runtime-journal:retention:*'"
        ).map_err(sql_error!())?;
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    pub fn task_decisions(
        &self,
        task_id: &str,
        now: i64,
    ) -> eliot_core::Result<Vec<eliot_core::api::TaskDecisionGroup>> {
        self.ensure_committed_reads()?;
        let mut items = Vec::new();
        items.extend(project_task_controls(&self.connection, now, task_id)?);
        project_task_owner_waits(&self.connection, now, &mut items, Some(task_id))?;
        project_task_scoped_waits(&self.connection, now, &mut items, Some((task_id, None)))?;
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
    let resumable = task.held_reason.as_deref().is_some_and(|reason| {
        reason == "blocked:owner_stop" || eliot_core::TaskBlocker::is_hold(reason)
    });
    let pause_pending = task_pending_kind_tx(db, task_id, "owner_stop")?;
    let resumable = resumable
        || (task
            .held_reason
            .as_deref()
            .is_some_and(eliot_core::TaskExecutionState::publication_verdict)
            && !task_has_open_integration_tx(db, task_id)?);
    if resumable || pause_pending {
        if !resumable || !super::tasks::task_infra_custody_open_on(db, task_id)? {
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
    let edit_now = matches!(
        task.status,
        TaskStatus::Ready | TaskStatus::Claimed | TaskStatus::Running | TaskStatus::Held
    );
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
    scope: Option<(&str, Option<&str>)>,
) -> eliot_core::Result<()> {
    // Keep t.id an unconditional primary-key lookup before expanding waits.
    let (predicate, bindings): (_, &[&dyn ToSql]) = match &scope {
        Some((task, Some(subject))) => ("t.id=?1 AND w.key=?2 LIMIT 1", &[task, subject]),
        Some((task, None)) => ("t.id=?1 LIMIT 32", &[task]),
        None => ("", &[]),
    };
    // Read each small driving side once; coarse predicates stay supersets
    // of the correlated ones.
    let mut statement = projection_query(
        db,
        &format!(
            "WITH stop_intents AS MATERIALIZED (
               SELECT task_id,gen,attempt_id,state FROM task_runtime_intents
                 INDEXED BY task_runtime_intents_pending
               WHERE state IN ('planned','sending','unknown') AND kind='stop'
             ),
             cleanup_open AS MATERIALIZED (
               SELECT task_id,json_extract(input,'$.scope.attempt_id') AS attempt_id,state
               FROM integration_steps INDEXED BY integration_steps_workspace_open
               WHERE kind='cleanup' AND state IN ('planned','sending','unknown')
             )
             SELECT w.key,json_extract(w.value,'$.value'),json_extract(w.value,'$.since'),t.id,
                w.key GLOB 'task-custody:*' OR COALESCE(s.state='unknown',0),
                EXISTS (
             SELECT 1 FROM cleanup_open o WHERE o.task_id=t.id AND o.state='unknown'
               AND 'task-cleanup:' || o.attempt_id=w.key)
         FROM tasks t, json_each(t.counters,'$.waits') w
         LEFT JOIN task_detector_steers s ON w.key GLOB 'task-steer:*'
           AND s.op_id=substr(w.key,length('task-steer:')+1)
         WHERE (w.key NOT GLOB 'task-steer:*' OR s.state IN ('planned','refused','unknown'))
           -- A superseded check can still own a writer. Its old timer
           -- alone, however, cannot block work.
           AND NOT (w.key GLOB 'task-check:*' AND EXISTS (
             SELECT 1 FROM check_runs c WHERE c.task_id=t.id
               AND c.id=substr(w.key,length('task-check:')+1)
               AND c.status='superseded' AND c.id NOT GLOB 'secret-scan-*' AND NOT EXISTS (
                 SELECT 1 {superseded} AND r.id=c.id)))
           AND (w.key NOT GLOB 'task-dependency:*' OR t.pending_edit_id IS NOT NULL)
           -- The current Stop already projects its live retry. Detached
           -- Attempts and separate Owner decisions remain visible.
           AND NOT (w.key='task-custody:' || t.current_attempt_id
             AND json_extract(w.value,'$.value.owner_action') IS NULL
             AND EXISTS (SELECT 1 FROM stop_intents i
               WHERE i.task_id=t.id AND i.gen=t.gen AND i.attempt_id=t.current_attempt_id
                 AND i.state IN ('sending','unknown')))
           -- An older release may have stored a retry for this parked cleanup.
           AND NOT (w.key='task-cleanup:' || t.current_attempt_id
             AND json_extract(w.value,'$.value.reason') IS 'task_cleanup_agent_not_quiescent'
             AND json_extract(w.value,'$.value.owner_action') IS NULL
             AND EXISTS (
               SELECT 1 FROM integration_steps j JOIN task_attempt_custody c
                 ON c.task_id=j.task_id AND c.gen=j.gen
                AND c.attempt_id=json_extract(j.input,'$.scope.attempt_id')
               WHERE j.task_id=t.id AND j.gen=t.gen AND j.kind='cleanup'
                 AND j.state IN ('planned','sending','unknown')
                 AND json_extract(j.input,'$.scope.attempt_id')=t.current_attempt_id
                 AND json_extract(j.admissions,'$.effect') IS NOT 'remove_remote_branch'
                 AND {}))",
            super::task_attempts::CUSTODY_BLOCKED_CLEANUP,
            superseded = super::tasks::SUPERSEDED_CHECK_WRITER,
        ),
        predicate,
        bindings,
    )?;
    let mut rows = statement.query(bindings).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let subject: String = row.get(0).map_err(sql_error!())?;
        let raw: String = row.get(1).map_err(sql_error!())?;
        let mut wait: OwnerWait = super::tasks::decode(&raw)?;
        // A previous release stored dispatch keys in the reason. Keep the
        // original binding, but never display it while the controller rebuilds.
        if subject.starts_with("task-dispatch:") && wait.reason.contains(" op_id=") {
            wait.reason = "Swarm could not confirm progress on the next step".to_owned();
        }
        if super::coordination::suppress_actionless_retained_wait(&subject, &wait) {
            continue;
        }
        let changed_at: i64 = row.get(2).map_err(sql_error!())?;
        let task: String = row.get(3).map_err(sql_error!())?;
        let custody_unknown: bool = row.get(4).map_err(sql_error!())?;
        let delivery = if wait.owner_action.is_some() {
            super::coordination::owner_wait_delivery_on(db, &subject)?
        } else {
            None
        };
        let check_custody = wait.reason == "check_custody_unproven";
        let mut choices = vec![action("inspect", "task.get", json!({"task_id":task}))];
        let mut binding = delivery.clone().unwrap_or(raw);
        let mut detail = None;
        if wait.reason == "task_cleanup_gate"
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
        if wait.reason == "gate:dependency"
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
            &wait.reason,
            None,
            choices,
        );
        entry.detail = detail;
        apply_owner_wait(db, &mut entry, delivery, wait)?;
        entry.blocks_work = custody_unknown || check_custody;
        entry.outcome_unknown = entry.blocks_work || row.get(5).map_err(sql_error!())?;
        items.push(entry);
    }
    Ok(())
}

fn project_checkpoint_custody(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    step: Option<&str>,
) -> eliot_core::Result<()> {
    // Exact requests go directly to the journal key; the Inbox list reads
    // only the open repository index, not completed integration history.
    let (path, exact) = if step.is_some() {
        ("", " AND id=?1")
    } else {
        (" INDEXED BY integration_steps_repo_open", "")
    };
    let mut statement = db
        .prepare_cached(&format!(
            "SELECT id,task_id,updated_at FROM integration_steps{path}
             WHERE kind<>'cleanup' AND state IN ('planned','sending','unknown')
               AND NOT (kind='push_main' AND state='planned' AND outcome IS 'gate_wait')
               AND kind='checkpoint_branch' AND sender_armed=1 AND sender_process IS NULL{exact}"
        ))
        .map_err(sql_error!())?;
    let mut rows = match step {
        Some(step) => statement.query([step]),
        None => statement.query([]),
    }
    .map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let id: String = row.get(0).map_err(sql_error!())?;
        let task: String = row.get(1).map_err(sql_error!())?;
        let updated_at: i64 = row.get(2).map_err(sql_error!())?;
        let reason = "checkpoint_sender_identity_unrecorded";
        let mut entry = item(
            OwnerInboxKind::TaskWait,
            format!("checkpoint-custody:{id}"),
            updated_at.to_string(),
            now,
            updated_at,
            reason,
            None,
            vec![action("inspect", "task.get", json!({"task_id":task}))],
        );
        entry.detail = Some(format!("Task {task}, checkpoint {id}."));
        apply_owner_wait(
            db,
            &mut entry,
            None,
            OwnerWait {
                reason: reason.to_owned(),
                next_step: "Sender identity is not recorded. This repository cannot publish until the outcome is established.".to_owned(),
                next_at_ms: None,
                owner_action: None,
            },
        )?;
        entry.outcome_unknown = true;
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
    // The open-owner-wait partial index covers exactly this filter: scan
    // the few hundred open waits instead of every owner mailbox row.
    let mut statement = db
        .prepare_cached(
            "SELECT thread,delivery_id,admitted_at,text FROM messages
             INDEXED BY messages_open_owner_wait
         WHERE recipient=0 AND owner_wait_closed_at IS NULL
           AND ((thread GLOB 'runtime-journal:*' AND thread NOT GLOB 'runtime-journal:retention:*')
                OR thread GLOB 'runtime-adoption:*'
                OR thread GLOB 'handoff:agent:*'
                OR thread GLOB 'update-stop:*' OR thread GLOB 'daemon-restart:*'
                OR thread GLOB 'daemon-panic:*' OR thread GLOB 'disk-reserve:*'
                OR thread GLOB 'store-writer:*' OR thread GLOB 'git:retention:*'
                OR thread GLOB 'turn-stall:task:*'
                OR thread GLOB 'task-check-stall:*'
                -- An older daemon can finish cleanup without closing this Envelope.
                OR (thread GLOB 'git-integration:*' AND EXISTS (
                    SELECT 1 FROM git_integration_custody j WHERE j.cleaned=0
                      AND j.command_id=substr(messages.thread,length('git-integration:')+1))))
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
        if super::coordination::suppress_actionless_retained_wait(&subject, &wait) {
            continue;
        }
        if task_stall_thread(&subject) {
            if wait.reason != eliot_core::limits::NATIVE_PROGRESS_STALLED_REASON
                && wait.reason != eliot_core::limits::NATIVE_TERMINAL_UNCONFIRMED_REASON
            {
                continue;
            }
            let Some(task_id) = active_task_stall_owner(db, &subject)? else {
                continue;
            };
            let mut entry = item(
                OwnerInboxKind::TaskWait,
                subject,
                delivery.clone(),
                now,
                admitted,
                &wait.reason,
                None,
                vec![action("inspect", "task.get", json!({"task_id": task_id}))],
            );
            apply_owner_wait(db, &mut entry, Some(delivery), wait)?;
            // Quiet is not a confirmed failure or a permission to interrupt.
            entry.blocks_work = false;
            items.push_task_stall(entry, task_id);
            continue;
        }
        let (informational, actions) = match subject.split(':').collect::<Vec<_>>().as_slice() {
            ["git-integration", ..] => {
                let id = &subject["git-integration:".len()..];
                (
                    false,
                    vec![action("inspect", "command.get", json!({"id": id}))],
                )
            }
            ["handoff", "agent", agent_id, generation] => {
                let generation = generation.parse::<i64>().map_err(|_| {
                    crate::Error::new(ErrorCode::Corrupt, "Handoff wait generation is invalid")
                })?;
                let Some(agent) = crate::load_agent_by_num(db, crate::parse_agent_id(agent_id)?)?
                    .filter(|agent| agent.generation == generation && !agent.archived)
                else {
                    continue;
                };
                let mut actions = vec![action("inspect", "agent.get", json!({"id": agent_id}))];
                if super::switch::handoff_resume_refusal(db, &agent)?.is_none() {
                    actions.push(action(
                        "resume",
                        "command.submit",
                        json!({"verb": "resume", "target": agent_id,
                               "expected_generation": generation, "args": {}}),
                    ));
                }
                (false, actions)
            }
            ["runtime-adoption", "agent", agent_id, generation] => {
                let agent_num = crate::parse_agent_id(agent_id)?;
                let generation = generation.parse::<i64>().map_err(|_| {
                    crate::Error::new(ErrorCode::Corrupt, "Runtime adoption generation is invalid")
                })?;
                let retained_capacity = crate::load_agent_record_if(
                    db,
                    agent_num,
                    Some(super::capacity::RESTART_RETAINED_RESERVATION),
                )?
                .is_some_and(|row| row.generation == generation);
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

fn task_stall_thread(subject: &str) -> bool {
    subject.starts_with("turn-stall:task:") || subject.starts_with("task-check-stall:")
}

fn active_task_stall_owner(db: &Connection, subject: &str) -> eliot_core::Result<Option<String>> {
    let (sql, key) = if let Some((runtime, _)) = subject
        .strip_prefix("turn-stall:task:")
        .and_then(|rest| rest.split_once(':'))
        .filter(|(runtime, turn)| !runtime.is_empty() && !turn.is_empty())
    {
        (
            "SELECT i.task_id FROM task_runtime_intents i
             JOIN task_attempts a USING(task_id,gen,attempt_id)
             JOIN tasks t ON t.id=i.task_id AND t.gen=i.gen
             WHERE i.op_id=?1 AND i.kind='start' AND i.source_state='open'
               AND a.status='running' AND t.status NOT IN ('done','cancelled')",
            runtime,
        )
    } else if let Some(check) = subject
        .strip_prefix("task-check-stall:")
        .filter(|id| !id.is_empty())
    {
        (
            "SELECT r.task_id FROM check_runs r
             JOIN tasks t ON t.id=r.task_id AND t.rev=r.rev AND t.gen=r.gen
             WHERE r.id=?1 AND r.status='running' AND t.status NOT IN ('done','cancelled')",
            check,
        )
    } else {
        return Ok(None);
    };
    db.query_row(sql, [key], |row| row.get(0))
        .optional()
        .map_err(sql_error!())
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
        // An archived Stop can still lack the turn outcome. Neither receipt
        // requires a decision once exit, drain and the absence of blocked
        // input are proven. Do not resolve either outcome by inference.
        if unknown
            && archived_ended
            && let (Some(agent), Some(generation)) = (target, generation)
            && crate::capacity::has_owned_exit_and_reader_drain_tx(db, agent, generation)?
            && queued_sends_blocked_by(db, agent, generation, "command", &id)?.is_empty()
        {
            continue;
        }
        let stop_turn = if unknown && verb == "stop" {
            let stop = crate::load_command_record(db, &id)?.ok_or_else(|| {
                crate::Error::new(ErrorCode::SourceIntegrity, "Projected stop disappeared")
            })?;
            super::lifecycle::unproven_stop_turn_on(db, &stop)?
        } else {
            None
        };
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
            .and_then(|outcome| {
                crate::workspace::unwritten_removal_phase(
                    eliot_core::WorkspaceMarker::read(outcome),
                    &id,
                )
            })
            .is_some();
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
            } else if !start_command && verb != "worktree.remove" {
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
            } else if start_command || removal_no_write {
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
        } else if verb == "worktree.remove" && !removal_no_write {
            projected.instructions = Some(
                "Git may have run. Compare the checkout path and branch with `git worktree list --porcelain` in the source repository. Leave the outcome unknown until guarded readback confirms removal."
                    .to_owned(),
            );
        } else if method == "command.submit" {
            let check = match verb.as_str() {
                "worktree.remove" => Some((
                    "The marker proves Git removal was never dispatched. Verify the checkout, its registration and the recorded branch before confirming failure.",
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
                    "{check} Swarm rechecks this command when its evidence changes. For {evidence}, run `swarm cmd resolve {id} --status {status} --reason \"<verified evidence>\"`."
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
            let queued =
                queued_sends_blocked_by(db, agent, generation, "command", &projected.subject)?;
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
    for row in rows {
        let (agent, generation, turn, since, seq, archived_ended) = row.map_err(sql_error!())?;
        let queued = queued_sends_blocked_by(db, agent, generation, "turn", &turn)?;
        if archived_ended
            && crate::capacity::has_owned_exit_and_reader_drain_tx(db, agent, generation)?
            && queued.is_empty()
        {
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
        projected.detail = Some("The agent stopped reporting before Swarm could confirm the result. Check the conversation and mark the turn completed, failed or interrupted so work can continue safely.".to_owned());
        projected.instructions = Some(format!(
            "After checking the session history, run `swarm turn resolve a{agent} --generation {generation} --turn-id {turn} --status <completed|failed|interrupted> --reason \"<verified evidence>\"`. Never resolve a turn that is still running."
        ));
        if !queued.is_empty() {
            projected.blocks_work = true;
            projected.detail = Some(format!(
                "Swarm cannot send the next messages until you verify how this turn ended. Waiting messages: {}",
                queued
                    .iter()
                    .map(|(id, verb)| format!("{id} ({verb})"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        items.push(projected);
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
    // A retained capacity reservation is rare: drive the outer scan from
    // the small reserved-capacity side and the event lookup from the rare
    // kind side instead of walking every lost Agent's full history.
    let query = format!(
        "SELECT a.id,a.generation,COALESCE(e.ts,a.updated_at),COALESCE(e.seq,0),
                json_extract(e.data,'$.missing')
         FROM agents a INDEXED BY agents_capacity_reserved LEFT JOIN events e ON e.seq=(
           SELECT retained.seq FROM events retained INDEXED BY events_kind
           WHERE retained.kind='capacity.retained' AND retained.agent=a.id AND retained.generation=a.generation
             AND retained.source='daemon'
           ORDER BY retained.seq DESC LIMIT 1)
         WHERE a.capacity_generation IS NOT NULL AND a.capacity_generation=a.generation AND {}",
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
        let later_turn: bool = row.get(10).map_err(sql_error!())?;
        let later_command: Option<String> = row.get(11).map_err(sql_error!())?;
        let pending_send: Option<String> = row.get(12).map_err(sql_error!())?;
        let (reason, blocks_work) = match switch_state.as_deref() {
            Some("accepted" | "queued" | "dispatched") => {
                ("Automatic handoff is in progress", false)
            }
            Some("unknown") => ("The automatic handoff outcome is unknown", true),
            _ if later_turn => ("A later turn started on the source Agent", true),
            _ if generation != current_generation => {
                ("The source Agent moved to another generation", true)
            }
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

#[derive(Deserialize)]
struct Observation {
    head: String,
    dirty_digest: Option<String>,
    dirty: Vec<GitPathStatus>,
}

pub(crate) struct MissingWorkObservation {
    pub seq: i64,
    pub dirty: Vec<GitPathStatus>,
    pub(super) head: String,
    pub(super) digest: Option<String>,
}

impl MissingWorkObservation {
    pub fn supports_reconciliation(&self) -> bool {
        self.digest.is_some()
            && !self.dirty.is_empty()
            && self.dirty.iter().all(|entry| {
                entry.original_path.is_none() && matches!(entry.status.as_str(), ".M" | ".D" | "??")
            })
    }
}

pub(crate) fn recorded_missing_work(
    db: &Connection,
    agent: i64,
    generation: i64,
    workspace: &str,
    outcome: &Value,
) -> eliot_core::Result<Option<MissingWorkObservation>> {
    let marker = &outcome["last_available_git_observation"];
    let Some(observed_at) = marker["observed_at"].as_i64() else {
        return Ok(None);
    };
    let event: Option<(i64, String)> = db
        .query_row(
            "SELECT seq, data FROM events INDEXED BY project_overview_git
             WHERE kind = 'git.changed' AND agent = ?1 AND generation = ?2
               AND ts = ?3 AND source = 'git'
               AND json_extract(data, '$.workspace') = ?4
               AND json_extract(data, '$.complete') = 1
             ORDER BY seq DESC LIMIT 1",
            params![agent, generation, observed_at, workspace],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((seq, data)) = event else {
        return Ok(None);
    };
    let Ok(observation) = serde_json::from_str::<Observation>(&data) else {
        return Ok(None);
    };
    if marker["head"].as_str() != Some(&observation.head)
        || marker["dirty_digest"].as_str() != observation.dirty_digest.as_deref()
        || marker["dirty_path_count"].as_u64() != Some(observation.dirty.len() as u64)
    {
        return Ok(None);
    }
    Ok(Some(MissingWorkObservation {
        seq,
        dirty: observation.dirty,
        head: observation.head,
        digest: observation.dirty_digest,
    }))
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
    project_worktree_receipts(db, now, items, bindings)
}

fn project_worktree_receipts(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    use crate::workspace::RetainedRemoval;
    let mut stmt = projection_query(
        db,
        "SELECT w.agent, w.target_generation, w.updated_at, w.repo_path, w.worktree_path,
                w.requested_branch, c.checkpoint_ref, w.outcome, c.state IS NULL,
                CASE WHEN w.phase='ready' THEN w.start_command_id END
         FROM workspaces w JOIN agents a ON a.id = w.agent
         LEFT JOIN git_checkpoints c
             ON c.agent = w.agent AND c.generation = w.target_generation
         WHERE ((w.phase = 'removed' AND a.archived = 0
           AND json_extract(w.outcome,'$.result.directory_absent_before_remove') = 1
           AND (c.state = 'snapshot'
                OR (json_extract(w.outcome,'$.last_available_git_observation.dirty') = 1
                    AND (json_extract(w.outcome,'$.work_in_git.observation_seq') IS NULL
                         OR json_extract(w.outcome,'$.work_in_git.dirty_digest') IS NOT
                            json_extract(w.outcome,'$.last_available_git_observation.dirty_digest')
                         OR json_extract(w.outcome,'$.work_in_git.head') IS NOT
                            json_extract(w.outcome,'$.last_available_git_observation.head')))))
            OR (w.phase = 'ready' AND json_valid(w.outcome)
                AND json_extract(w.outcome,'$.stage') = 'removal'
                AND json_extract(w.outcome,'$.result.state') = 'failed'
                AND EXISTS (SELECT 1 FROM artifacts art
                    WHERE art.agent=w.agent AND art.path=w.worktree_path
                      AND art.cleanup_rank=1 AND art.cleanup_state='registered')))",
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
                r.get::<_, Option<String>>(9)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (
            agent,
            generation,
            since,
            repo,
            worktree,
            branch,
            checkpoint,
            outcome,
            no_checkpoint,
            failed_start,
        ) = row.map_err(sql_error!())?;
        let outcome: Value = super::decode_json(&outcome)?;
        if let Some(start) = failed_start {
            let id = match crate::Store::failed_worktree_removal_on(
                db, agent, generation, &start, &outcome,
            )? {
                Some(RetainedRemoval::CheckGit(id)) => id,
                None => continue,
            };
            let mut blocked = item(
                OwnerInboxKind::Stuck,
                format!("worktree-removal:a{agent}:g{generation}"),
                format!("{id}:{since}"),
                now,
                since,
                "prior_cleanup_attempt",
                None,
                vec![action("inspect", "command.get", json!({"id": id}))],
            );
            let code = outcome["result"]["code"].as_str().unwrap_or("failed");
            blocked.detail = Some(format!(
                "Cleanup failed ({code}) and may have changed the working folder. Verify the branch and save any changes before removing it manually."
            ));
            blocked.instructions = Some(format!(
                "Inspect swarm cmd show {id}, the archive ref, branch and worktree registration before any further removal."
            ));
            blocked.blocks_work = true;
            blocked.outcome_unknown = true;
            items.push(blocked);
            continue;
        }
        let observed = recorded_missing_work(db, agent, generation, &worktree, &outcome)?;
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

#[cfg(test)]
#[test]
fn archived_worktree_keeps_its_fenced_removal_visible() {
    crate::store_regression_tests::register_test_harness_metadata();
    let path = std::env::temp_dir().join(format!("swarm-removal-{}.db", ulid::Ulid::generate()));
    let store = crate::Store::open(&path).unwrap();
    let db = &store.connection;
    // A legacy removal lacks start_command_id and generation on the marker.
    db.execute_batch(
        r#"INSERT INTO agents(id,generation,project,harness,profile,profile_snapshot,
               state,origin,observe_only,depth,control,created_at,updated_at,chat,project_scope,archived)
           VALUES(1,2,'fixture','fixture','fixture','{}','stopped','native',0,0,'self',10,10,0,'fixture',1);
           INSERT INTO commands(id,principal,method,payload_digest,target,generation,verb,
               args,state,outcome,created_at,updated_at,config_revision)
           VALUES('start','owner','command.submit',zeroblob(32),1,2,'launch','{}','applied',NULL,10,10,0),
                 ('remove','owner','command.submit',zeroblob(32),1,2,'worktree.remove',
                  '{"target_generation":2}','failed',
                  '{"stage":"removal","command_id":"remove","native_git_write_dispatched":true,
                    "result":{"state":"failed","code":"unavailable"}}',20,20,0);
           INSERT INTO workspaces(id,agent,target_generation,start_command_id,project,repo_path,repo_common_dir,
               requested_branch,base_oid,worktree_path,frozen_setup,phase,updated_at,outcome)
           SELECT 'agent:1',1,2,'start','fixture','repo','common','branch','base','path','[]','ready',20,outcome
           FROM commands WHERE id='remove';
           INSERT INTO artifacts(id,agent,generation,path,body,seq,custody_namespace)
           VALUES('tree',1,2,'path','{"kind":"worktree","state":"registered"}',1,
               (SELECT namespace FROM custody_binding WHERE singleton=1));"#,
    ).unwrap();
    let read = || {
        let workspace = store.get_workspace("a1").unwrap().unwrap();
        let id = store.failed_worktree_removal(&workspace).unwrap();
        let item = project_item(db, OwnerInboxKind::Stuck, "worktree-removal:a1:g2", 30).unwrap();
        (id, item)
    };
    let (id, item) = read();
    assert_eq!(id.as_deref(), Some("remove"));
    let item = item.unwrap();
    assert!(item.outcome_unknown && item.blocks_work);
    assert_eq!(item.choices.len(), 1);
    assert_eq!(item.choices[0].method, "command.get");
    assert_eq!(item.choices[0].args["id"], "remove");
    db.execute(
        r#"UPDATE commands SET args='{"target_generation":1}' WHERE id='remove'"#,
        [],
    )
    .unwrap();
    assert!(matches!(read(), (None, None)));
    db.execute(
        r#"UPDATE commands SET generation=1, args='{"target_generation":2}' WHERE id='remove'"#,
        [],
    )
    .unwrap();
    assert!(matches!(read(), (Some(_), Some(_))));
    db.execute("UPDATE commands SET args='{}' WHERE id='remove'", [])
        .unwrap();
    assert!(matches!(read(), (None, None)));
    db.execute("UPDATE commands SET generation=2 WHERE id='remove'", [])
        .unwrap();
    assert!(matches!(read(), (Some(_), Some(_))));
    db.execute_batch(
        "UPDATE commands SET outcome=json_set(outcome,'$.native_git_write_dispatched',json('false')) WHERE id='remove';
         UPDATE workspaces SET outcome=(SELECT outcome FROM commands WHERE id='remove') WHERE agent=1;"
    ).unwrap();
    assert!(matches!(read(), (None, None)));
    // A complete, no-write absence receipt leaves no owner entry.
    db.execute_batch(
        r#"UPDATE commands SET args='{"target_generation":2,"observe_missing":true}',
           outcome=json_set(outcome,'$.start_command_id','start','$.generation',2,
                '$.result.code','worktree_frozen_repository_absent') WHERE id='remove';"#,
    )
    .unwrap();
    db.execute("UPDATE workspaces SET outcome=(SELECT outcome FROM commands WHERE id='remove') WHERE agent=1",[]).unwrap();
    assert!(matches!(read(), (None, None)));
    let mut items = Vec::new();
    project_worktree_receipts(db, 30, &mut items, &[]).unwrap();
    assert!(items.is_empty());
    db.execute("UPDATE commands SET outcome=json_set(outcome,'$.native_git_write_dispatched',json('true')) WHERE id='remove'",[]).unwrap();
    assert!(matches!(read(), (Some(_), Some(_))));
    drop(store);
    std::fs::remove_file(path).unwrap();
}

// Collect once per Inbox read. Waits and claim receipts store exact scopes;
// an active execution identifies its route by the full binding, not its name.
fn work_hold_scopes(db: &Connection) -> eliot_core::Result<std::collections::HashSet<String>> {
    let mut stmt = db
        .prepare_cached(
            "SELECT t.provider_wait_scope,a.route_binding_json
         FROM tasks t LEFT JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
         WHERE t.status NOT IN ('done','cancelled')
         UNION ALL
         SELECT ids.value,NULL FROM tasks t JOIN task_admissions r ON r.id=(
             SELECT id FROM task_admissions WHERE task_id=t.id AND method='task.claim'
             ORDER BY created_at DESC,id DESC LIMIT 1)
         JOIN json_each(r.receipt,'$.claim_blockers') b JOIN json_each(b.value,'$.blocking_ids') ids
         WHERE t.status='ready' AND json_extract(r.receipt,'$.task.rev')=t.rev AND ids.type='text'
         UNION ALL
         SELECT NULL,json_extract(profile_snapshot,'$.accepted_route_binding') FROM agents
         WHERE archived=0 AND observe_only=0 AND state NOT IN ('stopped','failed','lost')
           AND json_type(profile_snapshot,'$.accepted_route_binding')='object'
           AND json_extract(profile_snapshot,'$._provider_probe') IS NOT 1",
        )
        .map_err(sql_error!())?;
    let mut rows = stmt.query([]).map_err(sql_error!())?;
    let mut scopes = std::collections::HashSet::new();
    while let Some(row) = rows.next().map_err(sql_error!())? {
        if let Some(scope) = row.get::<_, Option<String>>(0).map_err(sql_error!())? {
            scopes.insert(scope);
        }
        if let Some(raw) = row.get::<_, Option<String>>(1).map_err(sql_error!())?
            && let Ok(binding) = serde_json::from_str::<eliot_core::AcceptedRouteBinding>(&raw)
        {
            scopes.insert(binding.scope()?);
        }
    }
    Ok(scopes)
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
                  AND e.kind IN ('provider.hold_updated','provider.hold_probe_started',
                    'provider.hold_probe_outcome_unknown','provider.hold_cleared','provider.hold_probe_deferred')),0),
                EXISTS(SELECT 1 FROM commands c WHERE c.id=h.probe_command AND c.state IN ('accepted','queued','dispatched')),
                h.source, m.delivery_id, h.task_probe_op IS NOT NULL,
                CASE WHEN h.task_only=1
                          OR (h.kind='breaker' AND h.state='held'
                              AND h.next_probe_at IS NULL AND h.probe_outcome_unknown=0)
                         THEN m.text END, h.task_only
         FROM provider_holds h
         LEFT JOIN messages m ON m.thread='hold:' || h.scope
            AND m.recipient=0 AND m.owner_wait_closed_at IS NULL
         WHERE h.state IN ('held','probing')
           AND (h.task_only=0 OR h.probe_outcome_unknown=1 OR m.delivery_id IS NOT NULL)",
        "h.scope=?1", bindings)?;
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
                r.get::<_, bool>(16)?,
            ))
        })
        .map_err(sql_error!())?;
    let mut work_scopes = None;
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
            task_only,
        ) = row.map_err(sql_error!())?;
        let state = serde_json::from_value(Value::String(raw_state))
            .map_err(|_| crate::Error::new(ErrorCode::Corrupt, "invalid provider hold state"))?;
        if !unknown
            && state == eliot_core::ProviderHoldState::Held
            && (task_only || scope.starts_with("route:"))
        {
            let scopes = match &work_scopes {
                Some(scopes) => scopes,
                None => work_scopes.insert(work_hold_scopes(db)?),
            };
            if !scopes.contains(&scope) {
                continue;
            }
        }
        let kind = serde_json::from_value(Value::String(raw_kind)).map_err(|_| {
            crate::Error::new(ErrorCode::Corrupt, "invalid provider restriction kind")
        })?;
        let reset_at = next_probe.or(retry);
        let retained = task_hold_wait
            .as_deref()
            .map(serde_json::from_str::<OwnerWait>)
            .transpose()
            .map_err(|_| {
                crate::Error::new(ErrorCode::Corrupt, "invalid Task provider Hold Envelope")
            })?;
        // A Task can try the route even if no standalone probe was available
        // when the notice was sent. Keep its deadline and explain that distinction.
        let missing_target = retained
            .as_ref()
            .is_some_and(|wait| wait.reason == "probe_target_unavailable")
            && state == eliot_core::ProviderHoldState::Held
            && next_probe.is_some_and(|due| due <= now)
            && retry.is_none()
            && probe_command.is_none()
            && !task_probe
            && !unknown;
        let unattributed = eliot_core::is_unattributed_provider_hold(&scope);
        let needs_owner = unattributed
            || unknown
            || missing_target
            || (state == eliot_core::ProviderHoldState::Probing && !probe_active && !task_probe)
            || (state == eliot_core::ProviderHoldState::Held && reset_at.is_none());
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
        if !needs_owner || (task_probe && !unknown) {
            continue;
        }
        let mut choices = vec![action("inspect", "provider.holds", json!({}))];
        if state == eliot_core::ProviderHoldState::Held
            && probe_command.is_none()
            && !task_probe
            && !unknown
        {
            choices.push(action(
                "clear_hold",
                "provider.clear_hold",
                json!({
                    "scope":scope, "corrective_evidence":null, "expected_probe_command":null
                }),
            ));
        }
        if delivery.is_some() {
            let source = source
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| {
                    crate::Error::new(ErrorCode::Corrupt, "invalid provider Hold source")
                })?;
            let hold = eliot_core::ProviderHold {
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
            };
            let mut wait = super::provider_holds::hold_owner_wait(&hold);
            if let Some(retained) = retained {
                wait.owner_action = retained.owner_action;
                if missing_target {
                    wait.next_step = "An eligible Task can try this route. No standalone probe was available when Swarm sent the notice.".to_owned();
                }
                // A stopped Breaker Hold keeps the provider message written
                // at the stop; the probe Agent that produced it is gone.
                if kind == eliot_core::ProviderRestrictionKind::Breaker
                    && state == eliot_core::ProviderHoldState::Held
                    && next_probe.is_none()
                    && !unknown
                {
                    wait.next_step = retained.next_step.clone();
                }
                if kind == eliot_core::ProviderRestrictionKind::Auth
                    && state == eliot_core::ProviderHoldState::Held
                    && !unknown
                    && !task_probe
                    && next_probe.is_none()
                    && let Some(source) = hold.source.as_ref()
                {
                    choices.push(action(
                        "sign_in_provider",
                        "auth.login",
                        json!({"harness":source.harness,"revision":null}),
                    ));
                }
            }
            let mut projected = item(
                OwnerInboxKind::Hold,
                scope,
                json!([delivery, updated, seq, &wait]).to_string(),
                now,
                since,
                &wait.reason,
                None,
                choices,
            );
            projected.outcome_unknown = unknown;
            apply_owner_wait(db, &mut projected, delivery, wait)?;
            items.push(projected);
        } else {
            let reason = if unknown {
                "provider_probe_outcome_unknown"
            } else {
                "provider_hold_needs_owner_release"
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
            if state == eliot_core::ProviderHoldState::Held
                && probe_command.is_none()
                && !task_probe
                && !unknown
            {
                projected.instructions = Some(format!(
                    "Verify the provider restriction for this scope is resolved (rotated credentials, fixed configuration, or restored quota). Then run `swarm provider clear-hold {scope} --corrective-evidence <credentials_updated|configuration_updated|owner_verified>`. Clearing without verified corrective evidence re-holds on the next probe."
                ));
            }
            items.push(projected);
        }
    }
    Ok(())
}

/// An unknown artifact fences deletion of its ended maintenance probe.
/// Keep the Owner fallback visible until readback proves the exact outcome.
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
                a.updated_at, json_extract(art.body,'$.identity')
         FROM artifacts art INDEXED BY artifacts_unknown_agent
         JOIN agents a ON a.id = art.agent
         WHERE json_valid(art.body) AND json_extract(art.body, '$.state') = 'unknown'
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
                row.get::<_, Option<String>>(6)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (artifact_id, agent, generation, kind, created_at, since, scope) =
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
        if native_session
            && let Some(scope) = scope
            && crate::capacity::has_owned_exit_and_reader_drain_tx(db, agent, generation)?
        {
            projected.group = Some(eliot_core::api::OwnerInboxGroup {
                id: format!(
                    "probe:{}",
                    eliot_core::api::inference::sha256_hex(scope.as_bytes())
                ),
                affected: 1,
            });
        }
        projected.detail = Some("Swarm could not verify cleanup after a provider check. The check has ended, but cleanup is paused to protect the remaining data.".to_owned());
        projected.instructions = Some(if native_session {
            format!(
                "Restore access to the original session so Swarm can check it again. To keep a session outside cleanup, use `swarm artifact reconcile {artifact_id} --release-custody \"<reason>\"` only if no deletion is pending."
            )
        } else {
            format!(
                "Re-read the retained path with `swarm artifact reconcile {artifact_id}`. Probe cleanup retries automatically."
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
            "queued" => {
                "This provider needs sign-in before it can run work. Choose Sign in on the desktop and finish signing in."
            }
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

/// A failed Resume belongs to Agent detail unless work or custody is still open.
fn project_resume_failures(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    stats: &mut SwarmLiveness,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        concat!(
            "SELECT a.id,a.generation,c.id,c.updated_at,
             a.state <> 'stopped' AND length(trim(a.native_scope)) > 0
               AND length(trim(a.native_ref)) > 0 AND a.active_turn IS NULL
               AND NOT EXISTS (SELECT 1 FROM commands start WHERE start.target=a.id
                   AND (start.generation=a.generation OR start.expected_generation=a.generation)
                   AND start.verb IN ('launch','resume')
                   AND start.state IN ('accepted','queued','dispatched'))
               AND NOT EXISTS (SELECT 1 FROM processes p WHERE p.owner IN
                 ('agent:a'||a.id||'#'||a.generation,'workspace:a'||a.id||'#'||a.generation)
                 AND p.state IN ('running','unknown')),
             a.active_turn IS NOT NULL OR a.capacity_generation IS NOT NULL
               OR EXISTS (SELECT 1 FROM commands pending WHERE pending.target=a.id
                   AND pending.state IN ('accepted','queued','dispatched','unknown'))
               OR EXISTS (SELECT 1 FROM turns t WHERE t.agent=a.id AND t.state IN ('running','unknown'))
               OR EXISTS (SELECT 1 FROM goals g WHERE g.agent=a.id
                   AND json_extract(g.state,'$.status') IN ('active','blocked')),
             -- A message sent during startup need not be linked to the Resume.
             EXISTS (SELECT 1 FROM commands sent
                 WHERE sent.target=a.id AND sent.verb='send'
                   AND sent.state IN ('cancelled','rejected','failed')
                   AND NOT EXISTS (SELECT 1 FROM commands started WHERE started.target=a.id
                     AND started.verb IN ('launch','resume') AND started.state='applied'
                     AND (started.created_at,started.rowid)>(sent.created_at,sent.rowid)))
         FROM commands c INDEXED BY owner_inbox_resume_tip
         CROSS JOIN agents a ON a.id=c.target AND a.generation=c.generation
         WHERE ",
            super::coordination::owner_resume_failure_sql!(),
        ),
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
                row.get::<_, bool>(5)?,
                row.get::<_, bool>(6)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (agent, generation, id, since, resume_safe, pending, undelivered) =
            row.map_err(sql_error!())?;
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
        if workspace_wait.is_none()
            && !pending
            && !undelivered
            && crate::capacity::has_owned_exit_and_reader_drain_tx(db, agent, generation)?
        {
            continue;
        }
        let command = super::load_command(db, &id)?.ok_or_else(|| {
            crate::Error::new(
                ErrorCode::SourceIntegrity,
                "retained Resume failure disappeared",
            )
        })?;
        let failure = eliot_core::api::AgentResumeFailure::from_command(&command)?;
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
        let mut detail = format!("The agent could not resume: {}.", failure.reason);
        if undelivered {
            detail.push_str(" A message to this agent was not delivered. Resume the agent and resend the message if it is still needed.");
        }
        if let Some(cause) = failure.detail {
            detail.push_str(&format!(" {cause}"));
        }
        projected.detail = Some(detail);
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
                    AND p.role='plugin' AND p.state='running') ELSE 0 END
         FROM agents a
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
        let owner_linked = view
            .reason
            .as_ref()
            .is_some_and(|reason| reason.changed_by == "owner");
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

fn task_outcome_unknown(row: &super::task_attempts::TaskOwnerWaitRow) -> bool {
    row.dispatch_state == Some(TaskDispatchState::Unknown)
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
            match project_task_owner_wait(db, now, &row) {
                // Ordinary progress stays in Task detail. A dispatch failure,
                // uncertain effect or owner gate must never disappear with it.
                Ok(item)
                    if exact.is_none()
                        && row.intent_kind.is_none()
                        && item.choices.iter().all(|a| a.method == "task.get")
                        && item
                            .owner_wait()
                            .is_some_and(|wait| wait.owner_action.is_none())
                        && matches!(
                            item.reason.as_str(),
                            "queued"
                                | "done_pending"
                                | "dependency"
                                | "children"
                                | "integration_preparing"
                                | "integration_workflow_changed"
                                | "integration_ci_pending"
                                | "claim_gate_approved"
                                | "retained_claim_gate_approved"
                                | "task_claim_blocked_dependencies"
                                | "task_claim_blocked_capacity"
                                | "task_claim_blocked_scope"
                        ) => {}
                Ok(item) => items.push(item),
                // A Task whose wait cannot be read (broken route, corrupt
                // counters) degrades to its own entry: the rest of the
                // inbox and `swarm status` stay readable, and the Gate
                // decision still runs the full check when the owner acts.
                Err(error) => items.push(unreadable_task_owner_wait(&row, now, error)),
            }
        }
        if exact.is_some() || !full {
            return Ok(());
        }
    }
}

fn project_task_owner_wait(
    db: &Connection,
    now: i64,
    row: &super::task_attempts::TaskOwnerWaitRow,
) -> eliot_core::Result<OwnerInboxItem> {
    use super::coordination::owner_wait_delivery_on;
    use eliot_core::api::TaskStatus;

    let stopping = row.intent_kind == Some(TaskIntentKind::Stop);
    let outcome_unknown = task_outcome_unknown(row);
    // A parked Start can suspend the whole Attempt. A stopped family missing
    // evidence can also park the exact Stop. Both own the same custody item.
    let mut detail = row.detail.clone();
    let parked: Option<(OwnerWait, i64)> = if stopping
        && row.dispatch_state == Some(TaskDispatchState::Unknown)
        && row.status == TaskStatus::Cancelled
        && row.state_wait.is_none()
        && let (Some(attempt), Some(generation)) = (row.attempt_id.as_deref(), row.r#gen)
    {
        let saved: Option<(Option<String>, Option<i64>)> = db
            .query_row(
                "SELECT json_extract(t.counters,'$.waits.task-custody:' || ?2 || '.value'),
                        json_extract(t.counters,'$.waits.task-custody:' || ?2 || '.since')
                 FROM tasks t WHERE t.id=?1 AND t.current_attempt_id=?2 AND t.gen=?3 AND EXISTS (
                   SELECT 1 FROM task_runtime_intents s
                   WHERE s.task_id=?1 AND s.gen=?3 AND s.attempt_id=?2
                     AND ((s.kind='start' AND s.state IN ('sending','unknown')
                           AND json_extract(t.counters,'$.waits.task-custody:' || ?2 || '.value.next_at_ms') IS NULL)
                          OR (s.kind='stop' AND s.state='unknown' AND s.op_id=?4))
                     AND CASE WHEN json_valid(s.reason)
                       THEN json_extract(s.reason,'$.wait.owner_wait') IS 1 ELSE 0 END)",
                params![row.task_id, attempt, generation, row.intent_id],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<i64>>(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        saved
            .and_then(|(raw, since)| raw.zip(since))
            .map(|(raw, since)| super::tasks::decode::<OwnerWait>(&raw).map(|wait| (wait, since)))
            .transpose()?
            .filter(|(wait, _)| {
                wait.reason == "task_custody_unproven" && wait.owner_action.is_none()
            })
    } else {
        None
    };
    let (mut wait, delivery, since) = if let Some(ref current) = row.state_wait {
        let saved = current
            .saved
            .as_deref()
            .map(super::tasks::decode::<OwnerWait>)
            .transpose()?;
        // Held evidence (scanner, custody or probe) may change between
        // transitions. Preserve a more specific wait recorded by its controller.
        let mut wait = match saved {
            Some(wait)
                if !current.hold_probe_active
                    && (current.manager
                        || row.status != TaskStatus::Held
                        || wait.reason != current.reason) =>
            {
                wait
            }
            saved => {
                let mut live = super::tasks::task_owner_wait_on(db, &row.task_id, &current.reason)?;
                if live.owner_action.is_none()
                    || !matches!(current.reason.as_str(), "infra" | "children" | "analysis")
                {
                    live.next_at_ms = live
                        .next_at_ms
                        .or_else(|| saved.and_then(|wait| wait.next_at_ms));
                }
                live
            }
        };
        if wait.reason == "provider" {
            wait.next_at_ms = current.hold_due_ms.or(wait.next_at_ms);
        }
        if current.hold_probe_active {
            wait.next_step = "Read the result of the current provider probe.".to_owned();
            wait.owner_action = None;
        }
        // The queue fence can change without a Task transition.
        if row.status == TaskStatus::Queued
            && wait.reason == "queued"
            && let Some(blocker) =
                super::task_integration::queued_publication_blocker_on(db, &row.task_id)?
        {
            wait.next_step = blocker;
        }
        let delivery = if wait.owner_action.is_some() && wait.next_at_ms.is_none() {
            let prefix = if current.manager {
                "task-manager"
            } else {
                "task"
            };
            owner_wait_delivery_on(db, &format!("{prefix}:{}", row.task_id))?
        } else {
            None
        };
        (wait, delivery, current.since_ms)
    } else if let Some((wait, since)) = parked {
        if wait.next_at_ms.is_none() {
            detail = None;
        }
        (wait, None, since)
    } else if let Some(kind) = row.intent_kind {
        let blocked = if outcome_unknown {
            "unknown"
        } else {
            "blocked"
        };
        let wait = OwnerWait {
            reason: format!("task_{}_{blocked}", enum_text(kind)?),
            next_step: row.next_step.clone(),
            next_at_ms: row.retry_at_ms,
            owner_action: None,
        };
        (wait, None, row.changed_at_ms)
    } else {
        let reason = row.claim_reason.ok_or_else(|| {
            eliot_core::Error::new(
                ErrorCode::SourceIntegrity,
                "Invalid Task claim blocker reason",
            )
        })?;
        let owner_action = row
            .owner_action
            .as_ref()
            .filter(|_| row.retry_at_ms.is_none());
        let delivery = if owner_action.is_some() {
            owner_wait_delivery_on(db, &format!("task-claim:{}", row.task_id))?
        } else {
            None
        };
        let wait = OwnerWait {
            reason: format!("task_claim_blocked_{}", enum_text(reason)?),
            next_step: if row.next_step.is_empty() {
                "Swarm will retry admission when the blocker changes.".to_owned()
            } else {
                row.next_step.clone()
            },
            next_at_ms: row.retry_at_ms,
            owner_action: owner_action.cloned(),
        };
        (wait, delivery, row.changed_at_ms)
    };

    // The Step can be rescheduled without a Task transition.
    if (row.status == TaskStatus::Integrating || wait.reason == "integration_unknown")
        && let Some((due, outcome)) = db
            .query_row(
                &format!(
                    "SELECT deadline,outcome FROM ({}) WHERE task_id=?1 ORDER BY deadline LIMIT 1",
                    crate::Store::publication_deadlines()
                ),
                [&row.task_id],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)),
            )
            .optional()
            .map_err(sql_error!())?
    {
        wait.next_at_ms = Some(due);
        if outcome.as_deref() == Some("lease_lost") {
            wait.next_step = "The branch lease was rejected again. Swarm will read the branch tip before attempting a new push.".into();
        }
    }
    if stopping && row.state_wait.is_some() {
        wait.next_at_ms = row.retry_at_ms;
        wait.next_step = format!("{} {}", row.next_step, wait.next_step);
    }
    let mut choices = Vec::new();
    let mut inspect_args = json!({"task_id": row.task_id});
    // A claim receipt can name just the first blocker. Check the whole
    // current definition, including dependencies cancelled since admission.
    if row.intent_kind.is_none()
        && wait.owner_action.is_none()
        && matches!(
            wait.reason.as_str(),
            "dependency" | "task_claim_blocked_dependencies"
        )
        && db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks t, json_each(t.depends) dep
               WHERE t.id=?1 AND NOT EXISTS (
                 SELECT 1 FROM tasks d WHERE d.id=dep.value AND d.status<>'cancelled'))",
                [&row.task_id],
                |r| r.get::<_, bool>(0),
            )
            .map_err(sql_error!())?
    {
        wait.next_at_ms = None;
        wait.next_step =
            "This task cannot start because a task it needs was cancelled or is missing."
                .to_owned();
        wait.owner_action = Some(format!(
            "Edit the task to remove or replace that dependency, or cancel it with `swarm task cancel --task-id {} --expected-rev {} --reason dependency-unavailable`.",
            row.task_id, row.rev
        ));
        inspect_args["section"] = json!("detail");
    }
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
    if wait.reason == "blocked:owner_stop" && row.intent_kind.is_none() {
        wait.next_step = "You paused this task. It will not restart automatically.".to_owned();
        wait.owner_action =
            Some("Open the task and choose Resume to continue or Cancel to end it.".to_owned());
        inspect_args["section"] = json!("detail");
    }
    choices.push(action("inspect", "task.get", inspect_args));
    let mut executor_gate_id = None;
    let mut executor_can_approve = false;
    let mut executor_route_unavailable = false;
    let executor_gate = if row.status == TaskStatus::Held
        && matches!(wait.reason.as_str(), "gate:claim" | "gate:replace_executor")
    {
        match crate::Store::claim_task_gate_on(db, &row.task_id) {
            Ok(gate) => gate,
            Err(error)
                if error.failure_where.as_deref() == Some(crate::settings::TASK_ROUTING_INPUT)
                    && matches!(error.code, ErrorCode::Conflict | ErrorCode::ProfileError) =>
            {
                executor_route_unavailable = true;
                wait.owner_action = None;
                wait.next_step = if error.code == ErrorCode::Conflict {
                    "Check this Task's gate again after routing settings finish saving."
                } else {
                    "Check routing settings, then inspect this Task's gate again."
                }
                .to_owned();
                detail = Some(EXECUTOR_ROUTE_UNVERIFIED_DETAIL.to_owned());
                None
            }
            Err(error) => return Err(error),
        }
    } else {
        None
    };
    if let Some(gate) = executor_gate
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
    if !executor_route_unavailable
        && !executor_can_approve
        && wait.reason == "gate:replace_executor"
    {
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

/// Degraded wait reason for a Task whose wait cannot be projected: a broken
/// route, corrupt saved counters, or a failed Gate read. `swarm status`
/// names these entries so the broken Task stays visible there too.
pub const UNREADABLE_TASK_WAIT_REASON: &str = "task_wait_unreadable";

/// Saved detail when the executor route cannot be verified because routing
/// settings are still being published. The wait keeps its reason with reduced
/// actions; `swarm status` names the Task so the held route stays visible.
pub const EXECUTOR_ROUTE_UNVERIFIED_DETAIL: &str = "Executor route could not be verified.";

/// Degraded entry for a Task whose wait cannot be projected. Only this Task
/// loses its actions (inspect stays); known intent facts stay in the entry,
/// the unknown-outcome fence is preserved, and the Gate decision itself still
/// runs the full check when the owner acts on it.
fn unreadable_task_owner_wait(
    row: &super::task_attempts::TaskOwnerWaitRow,
    now: i64,
    error: eliot_core::Error,
) -> OwnerInboxItem {
    let cause = error.to_string();
    let kind = row.intent_kind.and_then(|value| enum_text(value).ok());
    let state = row.dispatch_state.and_then(|value| enum_text(value).ok());
    let operation = match (kind.as_deref(), state.as_deref()) {
        (Some(kind), Some(state)) => format!("{kind} operation with {state} outcome"),
        (Some(kind), None) => format!("{kind} operation"),
        (None, _) => "wait".to_owned(),
    };
    let attempt = match (row.attempt_id.as_deref(), row.r#gen) {
        (Some(attempt), Some(generation)) => {
            format!(" (attempt {attempt}, generation {generation})")
        }
        _ => String::new(),
    };
    let wait = OwnerWait {
        reason: UNREADABLE_TASK_WAIT_REASON.to_owned(),
        next_step: format!(
            "Task {} has an unresolved {operation}{attempt}; its wait could not be projected ({cause}). Inspect the Task, fix the cause, and its wait returns on the next read.",
            row.task_id,
        ),
        next_at_ms: None,
        owner_action: None,
    };
    let choices = vec![action(
        "inspect",
        "task.get",
        json!({"task_id": row.task_id}),
    )];
    let binding = json!([
        row.project_id,
        row.rev,
        row.status,
        row.transition_key,
        row.attempt_id,
        row.r#gen,
        row.intent_id,
        row.intent_kind,
        row.dispatch_state,
        Option::<String>::None,
        wait,
        Some(cause.clone()),
    ]);
    let mut projected = item(
        OwnerInboxKind::TaskWait,
        format!("task:{}", row.task_id),
        binding.to_string(),
        now,
        row.changed_at_ms,
        &wait.reason,
        None,
        choices,
    );
    // Preserve the saved wait detail alongside the projection error so the
    // known failure facts stay visible even when the wait cannot be decoded.
    projected.detail = Some(match &row.detail {
        Some(saved) => format!("{saved}\nWait projection failed: {cause}"),
        None => format!("Wait projection failed: {cause}"),
    });
    projected.wait = Some(wait);
    projected.blocks_work = true;
    projected.outcome_unknown = task_outcome_unknown(row);
    projected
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
           INDEXED BY messages_open_owner_wait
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
    }
}

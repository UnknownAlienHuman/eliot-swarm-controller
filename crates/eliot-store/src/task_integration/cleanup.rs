//! Released Workspace effects use the integration journal without a publication ticket.

use super::*;
use crate::task_attempts::{
    RELEASED_TASK_WORKSPACE, TASK_WORKSPACE_CLEANUP_FOR_START, TASK_WORKSPACE_CLEANUPS,
    TaskRestartCleanReleaseAuthorization, task_cleanup_workspace_on,
};
use crate::workspace::settle_task_cleanup_workspace_tx;
use eliot_core::api::{
    OwnerWait, TaskGateDecisionRequest, TaskGateState, TaskGateSubject, TaskGateView, is_git_oid,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskCleanupEffect {
    Archive,
    RemoveWorktree,
    RemoveBranch,
}

#[derive(PartialEq, Serialize, Deserialize)]
struct CleanupAdmission {
    effect: TaskCleanupEffect,
    workflow_rev: Option<i64>,
    // A late snapshot supplements the frozen archive. Never rewrite a Stop
    // receipt or move the archive ref to cover changes found at removal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    removal_wip: Option<TaskWip>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gate: Option<CleanupGate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restart_clean_release: Option<TaskRestartCleanReleaseAuthorization>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outside_root: Option<OutsideCleanupRoot>,
}

#[derive(PartialEq, Serialize, Deserialize)]
struct OutsideCleanupRoot {
    root: String,
    path: String,
}

#[derive(PartialEq, Serialize, Deserialize)]
struct CleanupGate {
    view: TaskGateView,
    writer_basis: String,
    decision_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct CleanupInput {
    scope: CommandScope,
}

#[derive(PartialEq)]
pub struct TaskCleanupStep {
    pub id: String,
    pub workspace: TaskWorkspaceCustody,
    pub quiescent: bool,
    pub archive_ref: String,
    pub archive_tip: Option<String>,
    pub tip: Option<String>,
    pub effect: TaskCleanupEffect,
    state: String,
    pub sender_boot: Option<String>,
    pub sender_armed: bool,
    pub sender_process: Option<ProcessIdentity>,
    task_rev: i64,
    admission: CleanupAdmission,
}

impl TaskCleanupStep {
    pub fn reconciling(&self) -> bool {
        self.state != "planned"
    }

    fn ordinary_quiescent(&self) -> bool {
        !self.sender_armed
            && self.sender_process.is_none()
            && self.quiescent
            && self.admission.restart_clean_release.is_none()
            && self.admission.gate.is_none()
    }

    /// The Stop WIP is a child of the checked-out tip. A later removal
    /// snapshot never changes either side of this original archive binding.
    pub fn branch_tip<'a>(&'a self, archive_tip: &'a str) -> &'a str {
        self.workspace
            .wip
            .as_ref()
            .filter(|wip| wip.commit == archive_tip)
            .map_or(archive_tip, |wip| wip.parent.as_str())
    }

    pub fn can_capture_removal_wip(&self) -> bool {
        self.effect == TaskCleanupEffect::RemoveWorktree
            && !self.reconciling()
            && self.admission.gate.is_none()
            && self.admission.restart_clean_release.is_none()
            && self.removal_wip().is_none()
    }

    pub fn removal_wip(&self) -> Option<&TaskWip> {
        self.admission.removal_wip.as_ref()
    }
}

impl Store {
    /// The dispatch key stays the step ID. A planned step can advance to
    /// another effect or freeze a removal WIP without changing its state.
    pub fn due_task_cleanup(
        &self,
        task: &str,
        now: i64,
        cleanup_root: &str,
        accept: impl Fn(&str) -> bool,
    ) -> Result<Option<(CommandScope, String, Option<String>)>> {
        self.ensure_committed_reads()?;
        let mut due = db!(self.connection.prepare_cached(&format!(
            "SELECT scope_json,COALESCE(id,json_extract(scope_json,'$.op_id')),dispatch_phase FROM ({TASK_WORKSPACE_CLEANUPS})
             WHERE task_id=?1 AND deadline<=?2 ORDER BY deadline,scope_json"
        ).replace(":cleanup_root", "?3")));
        let mut rows = db!(due.query(params![task, now, cleanup_root]));
        while let Some(row) = db!(rows.next()) {
            let id: String = db!(row.get(1));
            if accept(&id) {
                let scope: CommandScope = decode_step(&db!(row.get::<_, String>(0)))?;
                scope.validate()?;
                if scope.task != task {
                    return Err(cleanup_integrity());
                }
                return Ok(Some((scope, id, db!(row.get(2)))));
            }
        }
        Ok(None)
    }

    /// Return only the journal key. Project the full active step from a
    /// committed snapshot before preflight, never from inside this write.
    pub fn plan_task_cleanup(
        &mut self,
        candidate: &CommandScope,
        now: i64,
        update_accepted: bool,
        cleanup_root: &str,
    ) -> Result<Option<String>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let task = &candidate.task;
            let mut due = db!(tx.prepare_cached(&format!(
                "SELECT scope_json,id,state,rev FROM ({TASK_WORKSPACE_CLEANUP_FOR_START})
                 WHERE task_id=?1 AND deadline<=?2 AND json_extract(scope_json,'$.op_id')=?3
                 ORDER BY deadline,scope_json LIMIT 1"
            ).replace(":cleanup_root", "?4")));
            let row = db!(due
                .query_row(
                    params![task, now, candidate.op_id, cleanup_root],
                    |row| Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, i64>(3)?
                    )),
                )
                .optional());
            let Some((scope, id, state, rev)) = row else {
                return Ok(None);
            };
            let scope: CommandScope = decode_step(&scope)?;
            scope.validate()?;
            if scope != *candidate {
                return Err(cleanup_integrity());
            }
            // Only restart-clean can release a predecessor before handoff.
            // Ordinary cleanup no longer depends on the candidate daemon once
            // the Task ends or a successor owns a ready checkout.
            let released = released_workspace_on(tx, &scope, rev)?;
            if !released && !update_accepted && !cleanup_task_terminal_on(tx, &scope, rev)? {
                sync_cleanup_update_wait_tx(tx, &scope, now, true)?;
                return Ok(None);
            }
            sync_cleanup_update_wait_tx(tx, &scope, now, false)?;
            let mut removal_wip = None;
            let inherited_authorization = if let Some(id) = id {
                let (input, raw): (String, String) = db!(tx.query_row(
                    "SELECT input,admissions FROM integration_steps WHERE id=?1 AND kind='cleanup'",
                    [&id],
                    |row| Ok((row.get(0)?,row.get(1)?)),
                ));
                if decode_step::<CleanupInput>(&input)?.scope != scope {
                    return Err(cleanup_integrity());
                }
                let previous = decode_step::<CleanupAdmission>(&raw)?;
                let authorization = previous.restart_clean_release;
                // An already sent effect must still be reconciled after revocation.
                if matches!(state.as_deref(), Some("planned" | "failed"))
                    && let Some(proof) = &authorization
                    && !crate::task_attempts::task_restart_clean_release_authorization_valid_on(tx, &scope, proof)?
                {
                    cancel_unstarted_cleanup_tx(tx, &id, &scope, now)?;
                    return Ok(None);
                }
                if state.as_deref() != Some("failed") {
                    return Ok(Some(id));
                }
                // A prior move can leave the only checkout at a staged path.
                removal_wip = previous.removal_wip;
                authorization
            } else {
                None
            };
            let restart_clean_release = if let Some(authorization) = inherited_authorization {
                Some(authorization)
            } else if released {
                None
            } else {
                crate::task_attempts::task_restart_clean_release_authorization_on(tx, &scope, rev)?
            };
            if !cleanup_task_eligible_on(tx, &scope, rev, restart_clean_release.as_ref())? {
                return Ok(None);
            }
            // Freeze the original Start and its Workspace, without projecting
            // unrelated Runtime fields or scanning for live writers here.
            let (common, archive): (String, Option<String>) = db!(tx.query_row(
                "SELECT w.repo_common_dir,w.archive_oid FROM task_runtime_intents i
                 JOIN task_attempts a USING(task_id,gen,attempt_id)
                 JOIN task_attempt_custody c USING(task_id,gen,attempt_id)
                 JOIN workspaces w ON w.id=c.workspace_id AND w.agent IS NULL AND w.target_generation=c.gen
                 WHERE i.op_id=?1 AND i.kind='start' AND i.task_id=?2 AND i.gen=?3
                   AND i.attempt_id=?4 AND i.rev=?5 AND i.rev<=a.authorized_rev
                   AND (i.gen<>0 OR a.role<>'executor')",
                params![scope.op_id, task, scope.r#gen, scope.attempt_id, scope.rev],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()).ok_or_else(cleanup_integrity)?;
            let id = ulid::Ulid::generate().to_string();
            let admission = CleanupAdmission {
                effect: TaskCleanupEffect::Archive,
                workflow_rev: None,
                removal_wip,
                gate: None,
                restart_clean_release,
                outside_root: None,
            };
            let generation = scope.r#gen;
            plan_cleanup_tx(
                tx,
                params![
                    id,
                    task,
                    rev,
                    generation,
                    common,
                    encode_json(&CleanupInput { scope })?,
                    encode_json(&admission)?,
                    archive,
                    now
                ],
            )?;
            Ok(Some(id))
        })
    }

    pub fn task_cleanup_step(&self, id: &str) -> Result<TaskCleanupStep> {
        self.ensure_committed_reads()?;
        read_cleanup(&self.connection, id)
    }

    /// Freeze the scanned WIP before creating its write-once ref. This is
    /// still a planned removal and grants no permission to delete anything.
    pub fn plan_task_cleanup_wip(&mut self, id: &str, wip: TaskWip) -> Result<()> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let mut step = read_cleanup(tx, id)?;
            let workspace = &step.workspace;
            if !step.can_capture_removal_wip()
                || step.tip != step.archive_tip
                || step.tip.as_deref().map(|tip| step.branch_tip(tip)) != Some(&wip.parent)
                || workspace.comparison_base() != Some(&wip.scan.base)
                || !is_git_oid(&wip.commit)
                || !is_git_oid(&wip.scan.tree)
                || wip.scan.tip != wip.commit
                || wip.parent == wip.commit
            {
                return Err(cleanup_integrity());
            }
            require_cleanup_workspace_tx(tx, &step, false)?;
            require_cleanup_writers_closed(tx, &step)?;
            crate::check_runs::record_wip_finding_tx(tx, &workspace.scope, &wip)?;
            step.admission.removal_wip = Some(wip);
            retain_cleanup_admission_tx(tx, params![id, encode_json(&step.admission)?])
        })
    }

    pub fn begin_task_cleanup_effect(
        &mut self,
        id: &str,
        effect: TaskCleanupEffect,
        (tip, detached, creating): (&str, Option<&str>, bool),
        boot: &str,
        now: i64,
        update_accepted: bool,
    ) -> Result<Change<bool>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(mut step) = read_active_cleanup(tx, id)? else {
                return Ok(Change::without_events(false));
            };
            if step.reconciling() || step.effect != effect {
                return Ok(Change::without_events(false));
            }
            let scope = &step.workspace.scope;
            if !update_accepted
                && !released_workspace_on(tx, scope, step.task_rev)?
                && !cleanup_task_terminal_on(tx, scope, step.task_rev)?
            {
                let events =
                    record_cleanup_wait_tx(tx, id, scope, "planned", "update_acceptance", now)?;
                return Ok(Change {
                    value: false,
                    events,
                });
            }
            if !is_git_oid(tip) || step.tip.as_deref().is_some_and(|saved| saved != tip) {
                return Err(cleanup_integrity());
            }
            require_cleanup_workspace_tx(tx, &step, false)?;
            require_cleanup_writers_closed(tx, &step)?;
            let mut events = Vec::new();
            if step.effect != TaskCleanupEffect::Archive {
                if step.archive_tip.as_deref() != Some(tip) {
                    return Err(cleanup_integrity());
                }
                let (rev, workflow) = accepted_task_workflow(tx)?;
                let automatic = automatic_local_cleanup(tx, &step)?;
                if let Some(gate) = step.admission.gate.take() {
                    if workflow.gate.cleanup == "owner"
                        && (!automatic || gate.view.state == TaskGateState::Approved)
                        && cleanup_gate_matches(tx, &step, &gate, rev)?
                    {
                        step.admission.gate = Some(gate);
                    } else {
                        events.push(crate::tasks::task_gate_event(
                            tx,
                            &gate.view,
                            "task.gate_superseded",
                            now,
                        )?);
                    }
                }
                if workflow.gate.cleanup == "owner" && !automatic && !cleanup_approved(&step) {
                    if step.admission.gate.is_none() {
                        let gate = open_cleanup_gate(tx, &step, rev)?;
                        events.push(crate::tasks::task_gate_event(
                            tx,
                            &gate.view,
                            "task.gate_opened",
                            now,
                        )?);
                        step.admission.gate = Some(gate);
                        retain_cleanup_admission_tx(
                            tx,
                            params![id, encode_json(&step.admission)?],
                        )?;
                    }
                    events.extend(record_cleanup_wait_tx(
                        tx, id, scope, "planned", "gate", now,
                    )?);
                    return Ok(Change {
                        value: false,
                        events,
                    });
                }
                if !matches!(workflow.gate.cleanup.as_str(), "auto" | "owner") {
                    return Err(cleanup_integrity());
                }
                step.admission.workflow_rev = Some(rev);
            } else if creating {
                let input = step
                    .workspace
                    .preparation
                    .as_ref()
                    .ok_or_else(cleanup_integrity)?;
                crate::cleanup::reserve_task_ref_tx(tx, id, scope, input, &step.archive_ref, tip)?;
                if let Some(head) = detached {
                    if !is_git_oid(head)
                        || step.workspace.attempt.role != core::AttemptRole::Reviewer
                    {
                        return Err(cleanup_integrity());
                    }
                    crate::cleanup::reserve_task_ref_tx(
                        tx,
                        id,
                        scope,
                        input,
                        &format!("{}-detached", step.archive_ref),
                        head,
                    )?;
                }
            }
            advance(
                tx,
                StepFrom::CleanupPlanned,
                "sending",
                "new_oid=?2,admissions=?3,sender_boot=?4,outcome=NULL,updated_at=?5",
                params![id, tip, encode_json(&step.admission)?, boot, now],
            )?;
            Ok(Change {
                value: true,
                events,
            })
        })
    }

    pub fn require_task_cleanup_effect(&mut self, id: &str) -> Result<()> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| require_cleanup_sender_tx(tx, id))
    }

    pub fn settle_task_cleanup_effect(
        &mut self,
        id: &str,
        applied: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let mut step = read_cleanup(tx, id)?;
            if !step.reconciling() {
                return Err(cleanup_integrity());
            }
            require_cleanup_workspace_tx(tx, &step, true)?;
            let tip = step
                .tip
                .as_deref()
                .filter(|tip| is_git_oid(tip))
                .ok_or_else(cleanup_integrity)?;
            let scope = &step.workspace.scope;
            let terminal = cleanup_task_terminal_on(tx, scope, step.task_rev)?;
            let release_authorized = match step.admission.restart_clean_release.as_ref() {
                Some(authorization) => {
                    crate::task_attempts::task_restart_clean_release_authorization_valid_on(
                        tx,
                        scope,
                        authorization,
                    )?
                }
                None => terminal,
            };
            let authority_invalid =
                !terminal && step.admission.restart_clean_release.is_some() && !release_authorized;
            if !applied {
                if authority_invalid {
                    advance(tx, StepFrom::CleanupPending, "cancelled",
                        "outcome='restart_clean_authority_invalid',updated_at=?2", params![id, now])?;
                    crate::tasks::sync_task_notice_tx(tx, &wait_key(scope), None, now)?;
                    return Ok(vec![integration_event(
                        tx,
                        &scope.task,
                        id,
                        "task.workspace_cleanup_wait",
                        now,
                    )?]);
                }
                advance(tx, StepFrom::CleanupPending, "failed",
                    "outcome='not_sent',sender_armed=0,sender_process=NULL,updated_at=?2", params![id, now])?;
                crate::tasks::sync_task_notice_tx(tx, &wait_key(scope), None, now)?;
                return cleanup_wait_event(tx, id, scope, "effect_absent", now);
            }
            if authority_invalid && step.effect != TaskCleanupEffect::RemoveBranch {
                if step.effect == TaskCleanupEffect::Archive {
                    settle_task_cleanup_workspace_tx(tx, scope, Some(tip), false, now)?;
                }
                advance(tx, StepFrom::CleanupPending, "cancelled",
                    "outcome='restart_clean_authority_invalid',sender_boot=NULL,sender_armed=0,
                     sender_started=0,sender_process=NULL,observed_oid=?2,updated_at=?3",
                    params![id, tip, now])?;
                crate::tasks::sync_task_notice_tx(tx, &wait_key(scope), None, now)?;
                return Ok(vec![integration_event(
                    tx,
                    &scope.task,
                    id,
                    "task.workspace_cleanup_wait",
                    now,
                )?]);
            }
            let (state, effect, event) = match step.effect {
                TaskCleanupEffect::Archive => {
                    settle_task_cleanup_workspace_tx(tx, scope, Some(tip), false, now)?;
                    (
                        "planned",
                        TaskCleanupEffect::RemoveWorktree,
                        "task.workspace_archived",
                    )
                }
                TaskCleanupEffect::RemoveWorktree => (
                    "planned",
                    TaskCleanupEffect::RemoveBranch,
                    "task.workspace_checkout_removed",
                ),
                TaskCleanupEffect::RemoveBranch => {
                    settle_task_cleanup_workspace_tx(tx, scope, Some(tip), true, now)?;
                    (
                        "done",
                        TaskCleanupEffect::RemoveBranch,
                        "task.workspace_removed",
                    )
                }
            };
            step.admission.effect = effect;
            step.admission.workflow_rev = None;
            advance(tx, StepFrom::CleanupPending, state,
                "admissions=?2,sender_boot=NULL,sender_armed=0,sender_started=0,sender_process=NULL,
                 outcome=?3,observed_oid=?4,updated_at=?5",
                params![id, encode_json(&step.admission)?, (state == "done").then_some("ok"), tip, now],
            )?;
            crate::tasks::sync_task_notice_tx(tx, &wait_key(scope), None, now)?;
            Ok(vec![integration_event(tx, &scope.task, id, event, now)?])
        })
    }

    /// Park only an unsent ordinary step at its exact immutable Workspace.
    /// Restart-clean steps keep their authority-revocation path even when the
    /// lexical checkout cannot be used by this daemon.
    pub fn park_task_cleanup_outside_root(
        &mut self,
        id: &str,
        scope: &CommandScope,
        root: &str,
        path: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        self.task_write(|tx| {
            let Some(mut step) = read_active_cleanup(tx, id)? else {
                return Ok(Change::without_events(false));
            };
            if step.reconciling()
                || !step.ordinary_quiescent()
                || step.workspace.scope != *scope
                || step
                    .workspace
                    .preparation
                    .as_ref()
                    .is_none_or(|p| p.worktree_path != path)
                || !core::task_checkout_outside_root(root, path)
            {
                return Ok(Change::without_events(false));
            }
            if step
                .admission
                .outside_root
                .as_ref()
                .is_some_and(|park| park.root == root && park.path == path)
                && db!(tx.query_row(
                    "SELECT outcome IS 'workspace_outside_root' FROM integration_steps WHERE id=?1",
                    [id],
                    |row| row.get::<_, bool>(0),
                ))
            {
                return Ok(Change::without_events(true));
            }
            step.admission.outside_root = Some(OutsideCleanupRoot {
                root: root.to_owned(),
                path: path.to_owned(),
            });
            retain_cleanup_admission_tx(tx, params![id, encode_json(&step.admission)?])?;
            let events =
                record_cleanup_wait_tx(tx, id, scope, "planned", "workspace_outside_root", now)?;
            Ok(Change {
                value: true,
                events,
            })
        })
    }

    /// Both the worktree directory and the recorded repository are provably
    /// absent: the step finishes as done whatever effect it had reached, and
    /// nothing is touched.
    pub fn park_missing_task_repository(
        &mut self,
        observed: &TaskCleanupStep,
        now: i64,
    ) -> Result<Change<bool>> {
        self.task_write(|tx| {
            let Some(step) = read_active_cleanup(tx, &observed.id)? else {
                return Ok(Change::without_events(false));
            };
            // Terminal tasks close as before; released and restart-clean
            // steps are normally eligible too, so absence ends them as well
            // instead of deferring another 30 s platform_io retry.
            if step != *observed
                || !step.quiescent
                || !(cleanup_task_terminal_on(tx, &step.workspace.scope, step.task_rev)?
                    || cleanup_task_eligible_on(
                        tx,
                        &step.workspace.scope,
                        step.task_rev,
                        step.admission.restart_clean_release.as_ref(),
                    )?)
            {
                return Ok(Change::without_events(false));
            }
            let from = if step.reconciling() {
                StepFrom::CleanupPending
            } else {
                StepFrom::CleanupPlanned
            };
            let tip = step.tip.as_deref().filter(|tip| is_git_oid(tip));
            settle_task_cleanup_workspace_tx(tx, &step.workspace.scope, tip, true, now)?;
            advance(tx, from, "done",
                "admissions=?2,sender_boot=NULL,sender_armed=0,sender_started=0,sender_process=NULL,
                 outcome='worktree_and_repository_absent',observed_oid=?3,updated_at=?4",
                params![step.id.as_str(), encode_json(&step.admission)?, tip, now])?;
            crate::tasks::sync_task_notice_tx(tx, &wait_key(&step.workspace.scope), None, now)?;
            let events = vec![integration_event(
                tx,
                &step.workspace.scope.task,
                &step.id,
                "task.workspace_removed",
                now,
            )?];
            Ok(Change {
                value: true,
                events,
            })
        })
    }

    pub fn defer_task_cleanup(&mut self, id: &str, reason: &str, now: i64) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            // Planning froze the original start in the immutable cleanup input.
            // Recheck that exact receipt and Workspace by key. A wait authorizes
            // no effect, so it needs no Runtime, WIP or quiescence projection.
            let row = db!(tx
                .query_row(
                    "SELECT s.input,s.state,i.scope_json
                 FROM integration_steps s
                 LEFT JOIN task_attempts a ON a.task_id=s.task_id AND a.gen=s.gen
                   AND a.attempt_id=json_extract(s.input,'$.scope.attempt_id')
                 LEFT JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen
                   AND c.attempt_id=a.attempt_id
                 LEFT JOIN workspaces w ON w.id=c.workspace_id AND w.agent IS NULL
                   AND w.repo_common_dir=s.common_dir AND w.target_generation=c.gen
                 LEFT JOIN task_runtime_intents i ON i.op_id=json_extract(s.input,'$.scope.op_id')
                   AND w.id IS NOT NULL AND i.kind='start' AND i.task_id=c.task_id
                   AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.rev<=a.authorized_rev
                   AND i.rev=json_extract(s.input,'$.scope.rev')
                 WHERE s.id=?1 AND s.kind='cleanup' AND s.state IN ('planned','sending','unknown')",
                    [id],
                    |row| Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?
                    )),
                )
                .optional());
            let Some((input, state, start)) = row else {
                return Ok(Vec::new());
            };
            let CleanupInput { scope } = decode_step(&input)?;
            scope.validate()?;
            if decode_step::<CommandScope>(&start.ok_or_else(cleanup_integrity)?)? != scope {
                return Err(cleanup_integrity());
            }
            record_cleanup_wait_tx(tx, id, &scope, &state, reason, now)
        })
    }
}

pub(crate) fn task_cleanup_gate_on(
    conn: &Connection,
    task: &str,
    workspace: Option<&str>,
) -> Result<Option<TaskGateView>> {
    let (rev, workflow) = accepted_task_workflow(conn)?;
    if workflow.gate.cleanup != "owner" {
        return Ok(None);
    }
    let mut statement = db!(conn.prepare(
        "SELECT id FROM integration_steps
         WHERE task_id=?1 AND kind='cleanup' AND state='planned'
           AND json_extract(admissions,'$.gate.view.workflow_rev')=?2
           AND (?3 IS NULL OR json_extract(input,'$.scope.attempt_id')=?3)
         ORDER BY CASE json_extract(admissions,'$.gate.view.state') WHEN 'open' THEN 0 ELSE 1 END,id",
    ));
    let mut rows = db!(statement.query(params![task, rev, workspace]));
    while let Some(row) = db!(rows.next()) {
        let id: String = db!(row.get(0));
        let mut step = read_cleanup(conn, &id)?;
        if let Some(gate) = step.admission.gate.take()
            && cleanup_gate_matches(conn, &step, &gate, rev)?
        {
            return Ok(Some(gate.view));
        }
    }
    Ok(None)
}

pub(super) fn decide_cleanup_gate_tx(
    tx: &Transaction<'_>,
    request: &TaskGateDecisionRequest,
    now: i64,
) -> Result<bool> {
    let id: Option<String> = db!(tx
        .query_row(
            "SELECT id FROM integration_steps
         WHERE task_id=?1 AND kind='cleanup' AND state='planned'
           AND json_extract(admissions,'$.gate.view.id')=?2",
            params![request.task_id, request.gate_id],
            |row| row.get(0),
        )
        .optional());
    let Some(id) = id else { return Ok(false) };
    let mut step = read_cleanup(tx, &id)?;
    let mut gate = step.admission.gate.take().ok_or_else(cleanup_integrity)?;
    let (rev, workflow) = accepted_task_workflow(tx)?;
    crate::tasks::require_open_task_gate(request, &gate.view)?;
    if workflow.gate.cleanup != "owner" || !cleanup_gate_matches(tx, &step, &gate, rev)? {
        return Err(stale(
            "Cleanup Gate changed. Read the current Workspace Gate.",
        ));
    }
    let (state, outcome) = if request.reject.is_some() {
        gate.view.state = TaskGateState::Rejected;
        ("cancelled", Some("gate_rejected"))
    } else {
        require_cleanup_workspace_tx(tx, &step, false)?;
        require_cleanup_writers_closed(tx, &step)?;
        gate.view.state = TaskGateState::Approved;
        ("planned", None)
    };
    gate.decision_id = Some(request.id.clone());
    step.admission.gate = Some(gate);
    advance(
        tx,
        StepFrom::CleanupPlanned,
        state,
        "outcome=?2,admissions=?3,updated_at=?4",
        params![id, outcome, encode_json(&step.admission)?, now],
    )?;
    crate::tasks::sync_task_notice_tx(tx, &wait_key(&step.workspace.scope), None, now)?;
    Ok(true)
}

fn open_cleanup_gate(conn: &Connection, step: &TaskCleanupStep, rev: i64) -> Result<CleanupGate> {
    let task = &step.workspace.scope.task;
    let summary = task_summary(conn, task)?;
    Ok(CleanupGate {
        view: crate::tasks::open_task_gate_on(conn, &summary, rev, cleanup_subject(step)?)?,
        writer_basis: cleanup_writer_basis(step)?,
        decision_id: None,
    })
}

fn cleanup_subject(step: &TaskCleanupStep) -> Result<TaskGateSubject> {
    Ok(TaskGateSubject::Cleanup {
        step_id: step.id.clone(),
        workspace_id: step.workspace.scope.attempt_id.clone(),
        archive_ref: step.archive_ref.clone(),
        archive_oid: step.archive_tip.clone().ok_or_else(cleanup_integrity)?,
    })
}

fn cleanup_writer_basis(step: &TaskCleanupStep) -> Result<String> {
    let workspace = &step.workspace;
    Ok(core::task_revision_digest(
        encode_json(&(
            &workspace.scope,
            &workspace.preparation,
            &workspace.workspace_process,
            &workspace.stop_proof,
        ))?
        .as_bytes(),
    ))
}

fn cleanup_gate_matches(
    conn: &Connection,
    step: &TaskCleanupStep,
    gate: &CleanupGate,
    workflow_rev: i64,
) -> Result<bool> {
    let task = &step.workspace.scope.task;
    let summary = task_summary(conn, task)?;
    Ok(
        matches!(summary.status, TaskStatus::Done | TaskStatus::Cancelled)
            && &gate.view.task_id == task
            && gate.view.rev == summary.rev
            && gate.view.rev == step.task_rev
            && gate.view.r#gen == summary.r#gen
            && gate.view.workflow_rev == workflow_rev
            && gate.view.policy_rev == crate::tasks::task_gate_policy_revision(conn, task)?
            && step.effect != TaskCleanupEffect::Archive
            && gate.view.subject == cleanup_subject(step)?
            && gate.writer_basis == cleanup_writer_basis(step)?,
    )
}

fn cleanup_approved(step: &TaskCleanupStep) -> bool {
    step.admission.gate.as_ref().is_some_and(|gate| {
        gate.view.state == TaskGateState::Approved && gate.decision_id.is_some()
    })
}

fn read_cleanup(conn: &Connection, id: &str) -> Result<TaskCleanupStep> {
    read_active_cleanup(conn, id)?.ok_or_else(|| stale("Cleanup Step is no longer active"))
}

fn read_active_cleanup(conn: &Connection, id: &str) -> Result<Option<TaskCleanupStep>> {
    let row = db!(conn.query_row(
        "SELECT input,admissions,state,new_oid,sender_boot,sender_armed,sender_process,rev,common_dir
         FROM integration_steps WHERE id=?1 AND kind='cleanup' AND state IN ('planned','sending','unknown')",
        [id], |row| Ok((row.get::<_, String>(0)?,row.get::<_, String>(1)?,row.get::<_, String>(2)?,
            row.get(3)?,row.get(4)?,row.get(5)?,row.get::<_, Option<String>>(6)?,row.get(7)?,row.get::<_, String>(8)?)),
    ).optional());
    let Some((input, admission, state, tip, boot, armed, process, rev, common)) = row else {
        return Ok(None);
    };
    let input: CleanupInput = decode_step(&input)?;
    let admission: CleanupAdmission = decode_step(&admission)?;
    let (workspace, archive_tip, quiescent) = task_cleanup_workspace_on(conn, &input.scope)?;
    if workspace
        .preparation
        .as_ref()
        .is_none_or(|workspace| workspace.repo_common_dir != common)
    {
        return Err(cleanup_integrity());
    }
    let branch = workspace.scope.workspace_branch(workspace.attempt.role);
    let suffix = branch
        .strip_prefix("swarm/")
        .ok_or_else(cleanup_integrity)?;
    Ok(Some(TaskCleanupStep {
        id: id.to_owned(),
        workspace,
        quiescent,
        archive_ref: format!("refs/swarm/archive/{suffix}"),
        archive_tip,
        tip,
        effect: admission.effect,
        state,
        sender_boot: boot,
        sender_armed: armed,
        sender_process: process.as_deref().map(decode_step).transpose()?,
        task_rev: rev,
        admission,
    }))
}

pub(super) fn require_cleanup_sender_tx(conn: &Transaction<'_>, id: &str) -> Result<()> {
    let (cleanup, sending): (bool, bool) = db!(conn.query_row(
        "SELECT kind='cleanup',state='sending' FROM integration_steps WHERE id=?1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    if !cleanup {
        return Ok(());
    }
    if !sending {
        return Err(cleanup_integrity());
    }
    let step = read_cleanup(conn, id)?;
    require_cleanup_workspace_tx(conn, &step, false)?;
    require_cleanup_writers_closed(conn, &step)?;
    if step.effect != TaskCleanupEffect::Archive {
        let (rev, workflow) = accepted_task_workflow(conn)?;
        let authorized = match workflow.gate.cleanup.as_str() {
            "auto" => step.admission.gate.is_none(),
            "owner" if automatic_local_cleanup(conn, &step)? => true,
            "owner" => match &step.admission.gate {
                Some(gate) if cleanup_approved(&step) => {
                    cleanup_gate_matches(conn, &step, gate, rev)?
                }
                _ => false,
            },
            _ => false,
        };
        if step.admission.workflow_rev != Some(rev) || !authorized {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "The cleanup Gate changed before the effect",
            ));
        }
    }
    Ok(())
}

// The archive already pins the work. An explicit Owner gate still governs
// retirement of the final branch, independently of the checkout's lifetime.
fn automatic_local_cleanup(conn: &Connection, step: &TaskCleanupStep) -> Result<bool> {
    let scope = &step.workspace.scope;
    Ok(step.effect == TaskCleanupEffect::RemoveWorktree
        || db!(conn.query_row(
            "SELECT gen>?2 FROM tasks WHERE id=?1",
            params![scope.task, scope.r#gen],
            |row| row.get::<_, bool>(0),
        )))
}

fn require_cleanup_workspace_tx(
    conn: &Connection,
    step: &TaskCleanupStep,
    allow_reconciled_effect: bool,
) -> Result<()> {
    let scope = &step.workspace.scope;
    let eligible = cleanup_task_eligible_on(
        conn,
        scope,
        step.task_rev,
        step.admission.restart_clean_release.as_ref(),
    )?;
    let settling_previous_effect = allow_reconciled_effect
        && step.reconciling()
        && step.admission.restart_clean_release.is_some();
    if !(eligible || settling_previous_effect) || !step.quiescent {
        return Err(Error::new(
            ErrorCode::AgentNotQuiescent,
            "Terminal Workspace needs confirmed writer exit",
        ));
    }
    Ok(())
}

fn cleanup_task_eligible_on(
    conn: &Connection,
    scope: &CommandScope,
    task_rev: i64,
    restart_clean_release: Option<&TaskRestartCleanReleaseAuthorization>,
) -> Result<bool> {
    if released_workspace_on(conn, scope, task_rev)? {
        return Ok(true);
    }
    let Some(authorization) = restart_clean_release else {
        return Ok(false);
    };
    crate::task_attempts::task_restart_clean_release_authorization_valid_on(
        conn,
        scope,
        authorization,
    )
}

fn released_workspace_on(conn: &Connection, scope: &CommandScope, task_rev: i64) -> Result<bool> {
    let mut query = db!(conn.prepare_cached(&format!(
        "SELECT EXISTS(SELECT 1 FROM task_attempt_custody c
         JOIN tasks t ON t.id=c.task_id
         JOIN task_attempts a ON a.task_id=c.task_id AND a.gen=c.gen AND a.attempt_id=c.attempt_id
         WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3
           AND (t.rev=?4 OR (t.rev>?4 AND c.gen<t.gen)) AND {RELEASED_TASK_WORKSPACE})"
    )));
    Ok(db!(query.query_row(
        params![scope.task, scope.r#gen, scope.attempt_id, task_rev],
        |row| row.get(0),
    )))
}

fn cleanup_task_terminal_on(
    conn: &Connection,
    scope: &CommandScope,
    task_rev: i64,
) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT status IN ('done','cancelled') AND rev=?2 FROM tasks WHERE id=?1",
        params![scope.task, task_rev],
        |row| row.get(0),
    )))
}

fn cancel_unstarted_cleanup_tx(
    tx: &Transaction<'_>,
    id: &str,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    advance(
        tx,
        StepFrom::CleanupUnstarted,
        "cancelled",
        "outcome='restart_clean_authority_invalid',updated_at=?2",
        params![id, now],
    )?;
    crate::tasks::sync_task_notice_tx(tx, &wait_key(scope), None, now)?;
    Ok(())
}

fn require_cleanup_writers_closed(tx: &Transaction<'_>, step: &TaskCleanupStep) -> Result<()> {
    let preparation = step
        .workspace
        .preparation
        .as_ref()
        .ok_or_else(cleanup_integrity)?;
    let workspace = &preparation.worktree_path;
    crate::cleanup::require_workspace_unreserved(
        tx,
        workspace,
        Some(&preparation.repo_common_dir),
    )?;
    crate::work_truth::require_workspace_agents_idle(tx, workspace, None)?;
    if Store::has_open_git_sources_within_on(tx, workspace)? {
        return Err(Error::new(
            ErrorCode::AgentNotQuiescent,
            "A Git source in the Task Workspace is still open",
        ));
    }
    Ok(())
}

fn wait_key(scope: &CommandScope) -> String {
    format!("task-cleanup:{}", scope.attempt_id)
}

fn sync_cleanup_update_wait_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
    blocked: bool,
) -> Result<()> {
    let key = wait_key(scope);
    if blocked {
        // Before planning there may be no Step. Update acceptance has no deadline.
        crate::tasks::sync_task_notice_tx(
            tx,
            &key,
            Some(&OwnerWait {
                reason: "task_cleanup_update_acceptance".to_owned(),
                next_step: "Swarm will retry Workspace cleanup after this daemon update is accepted and rollback is no longer possible.".to_owned(),
                next_at_ms: None,
                owner_action: None,
            }),
            now,
        )?;
    } else if db!(tx.query_row(
        "SELECT json_extract(counters,?2) IS 'task_cleanup_update_acceptance' FROM tasks WHERE id=?1",
        params![scope.task, format!("$.waits.\"{key}\".value.reason")],
        |row| row.get::<_, bool>(0),
    )) {
        crate::tasks::sync_task_notice_tx(tx, &key, None, now)?;
    }
    Ok(())
}

fn record_cleanup_wait_tx(
    tx: &Transaction<'_>,
    id: &str,
    scope: &CommandScope,
    state: &str,
    reason: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let previous: Option<String> = db!(tx.query_row(
        "SELECT outcome FROM integration_steps WHERE id=?1",
        [id],
        |row| row.get(0),
    ));
    // The retry clock lives in the Store deadline, so a step whose state
    // and outcome have not changed is not advanced again, whatever the
    // outcome is. The first occurrence of an outcome is still written and
    // still gives the first retry after 30 s. A wait that asks the Owner
    // for an action has no timer: this match is the only list, and the
    // deadline and dispatch queries read the stored wait. Every other code
    // is a failed or racing read, a process that may still exit, or an
    // update the step retries itself, so those keep their 30 s clock in
    // the row the first time and in the dispatcher afterwards. A repeated
    // wait never publishes a second event, which retention keeps forever.
    // A selected gate try always advances: a current gate is parked out
    // of selection, so a selected one is stale.
    let decision = match reason {
        "gate" => Some((
            "Swarm will preserve the archive and recheck branch retirement policy.",
            "Approve branch removal or reject it to keep the archived branch.",
        )),
        "workspace_outside_root" => Some((
            "Swarm is keeping the retained checkout untouched because it belongs outside this daemon's worktree root.",
            "Use the daemon root that owns this Workspace; do not move or rebind the checkout.",
        )),
        "dirty_workspace" => Some((
            "Swarm will recheck the archived Workspace on a new Task event or daemon restart.",
            "Preserve or remove uncommitted files before cleanup can proceed.",
        )),
        "repository_absent" => Some((
            "Swarm will recheck the original repository on a new Task event or daemon restart.",
            "Restore the original checkout and its Git common directory before retrying cleanup.",
        )),
        "archive_collision" => Some((
            "Swarm will recheck the archive ref on a new Task event or daemon restart.",
            "The archive ref lacks the recorded tip; restore it, keep other commits under another ref.",
        )),
        "protected_content" => Some((
            "Swarm will recheck the checkout on a new Task event or daemon restart.",
            "A reserved name or a repository or configuration entry is inside the checkout; rename it or move it out.",
        )),
        _ => None,
    };
    let same = previous.as_deref() == Some(reason);
    let next = if state == "planned" {
        "planned"
    } else {
        "unknown"
    };
    let unchanged = same && state == next && reason != "gate";
    let from = if state == "planned" {
        StepFrom::CleanupPlanned
    } else {
        StepFrom::CleanupPending
    };
    if !unchanged {
        advance(
            tx,
            from,
            next,
            "outcome=?2,updated_at=?3",
            params![id, reason, now],
        )?;
    }
    let wait = decision.map(|(next_step, action)| OwnerWait {
        reason: format!("task_cleanup_{reason}"),
        next_step: next_step.to_owned(),
        next_at_ms: None,
        owner_action: Some(action.to_owned()),
    });
    crate::tasks::sync_task_notice_tx(tx, &wait_key(scope), wait.as_ref(), now)?;
    if same {
        return Ok(Vec::new());
    }
    cleanup_wait_event(tx, id, scope, reason, now)
}

fn cleanup_wait_event(
    tx: &Transaction<'_>,
    id: &str,
    scope: &CommandScope,
    reason: &str,
    now: i64,
) -> Result<Vec<Event>> {
    Ok(vec![insert_task_event(
        tx,
        now,
        "task.workspace_cleanup_wait",
        &scope.task,
        json!({"task_id":scope.task,"step_id":id,"workspace_id":scope.attempt_id,"reason":reason}),
    )?])
}

fn cleanup_integrity() -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        "Cleanup IntegrationStep does not match its retained Workspace",
    )
}

#[cfg(test)]
#[test]
fn cleanup_dispatch_detects_progress_with_the_same_planned_step() {
    crate::store_regression_tests::register_test_harness_metadata();
    let path = std::env::temp_dir().join(format!("swarm-phase-{}.db", ulid::Ulid::generate()));
    let mut store = Store::open(&path).unwrap();
    let db = &store.connection;
    db.execute_batch(
        r#"INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,project_id,
              budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,counters,created_at,updated_at,current_attempt_id)
           VALUES ('t',1,1,'done','fixture','[]','report','direct',0,'[]','project','t',1,0,0,'{}',1,1,'a');
           INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
              budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
           VALUES ('t',1,'a',1,'executor',1,'parked','spent','observed',1,'{}',1,1);
           INSERT INTO workspaces(id,target_generation,project,repo_path,repo_common_dir,
              requested_branch,base_oid,worktree_path,frozen_setup,phase,updated_at)
           VALUES ('task:a',1,'project','repo','common','branch','base','path','[]','ready',1);
           INSERT INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,workspace_id,updated_at)
           VALUES ('t',1,'a','task','task:a',1);
           INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,state,scope_json,created_at,updated_at)
           VALUES ('start','t',1,1,'a','start','applied','{"task":"t","rev":1,"gen":1,"attempt_id":"a","op_id":"start"}',1,1);
           INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,transport,admissions,updated_at)
           SELECT 'step',task_id,rev,gen,'common','cleanup','planned',json_object('scope',json(scope_json)),
              'null','{"effect":"remove_worktree"}',2 FROM task_runtime_intents;"#,
    ).unwrap();
    let due = || {
        store
            .due_task_cleanup("t", 10, "", |id| id == "step")
            .unwrap()
            .unwrap()
    };
    let remove_tree = due();
    db.execute_batch("UPDATE integration_steps SET updated_at=3")
        .unwrap();
    assert_eq!(due(), remove_tree);
    db.execute_batch(
        "UPDATE integration_steps SET admissions=json_set(admissions,'$.removal_wip.commit','tip')",
    )
    .unwrap();
    let wip = due();
    assert_ne!(wip, remove_tree);
    db.execute_batch(
        "UPDATE integration_steps SET admissions=json_set(admissions,'$.effect','remove_branch')",
    )
    .unwrap();
    let remove_branch = due();
    assert_ne!(remove_branch, wip);
    assert_ne!(remove_branch, remove_tree);
    assert_eq!(due(), remove_branch);

    // A fresh controller sees the retained operation immediately. During
    // this boot its ordinary suppression key leaves only the specific wait.
    db.execute_batch(
        r#"UPDATE integration_steps SET admissions=json_remove(admissions,'$.removal_wip');
           UPDATE task_attempts SET route_binding_json='{"route_id":"r","routes_rev":1,"harness":"fixture",
               "verified_version":"1","model":"m","account_id":"account","process_profile_id":"profile","process_profile_rev":"rev"}';
           UPDATE task_attempt_custody SET stop_proof_json='{"kind":"confirmed_absent","observed_at_ms":2}';"#,
    ).unwrap();
    let observed = store.task_cleanup_step("step").unwrap();
    // A concurrent settlement wins over a stale close: nothing is touched.
    store
        .connection
        .execute_batch("UPDATE integration_steps SET sender_armed=1")
        .unwrap();
    assert!(
        !store
            .park_missing_task_repository(&observed, 4)
            .unwrap()
            .value
    );
    // No parked state remains: an active cleanup row is always dispatchable.
    let cleanup = ("cleanup", "step", None);
    assert!(
        store
            .prepare_task_dispatch_wait("t", &[cleanup])
            .unwrap()
            .is_some()
    );
    let mixed = store
        .prepare_task_dispatch_wait(
            "t",
            &[
                cleanup,
                ("runtime", "other", None),
                ("runtime", "another", None),
            ],
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        mixed.reason,
        "Swarm could not confirm progress on workspace cleanup; the agent operation"
    );
    // A lagged controller must recover the same scoped wake as the live bus.
    let through = store.high_water().unwrap();
    let completed = |agent: Option<i64>, task: &str| {
        store
            .connection
            .execute(
                "INSERT INTO events(ts,kind,family,agent,generation,source,data)
             VALUES (7,'turn.completed','turn',?1,1,'runtime_exit',
                     json_object('task_id','t','scope',json_object('task',?2)))",
                params![agent, task],
            )
            .unwrap();
        store.connection.last_insert_rowid()
    };
    completed(Some(1), "t");
    completed(None, "other");
    assert_eq!(store.task_dispatch_wake_after("t", through).unwrap(), None);
    let seq = completed(None, "t");
    assert_eq!(
        store.task_dispatch_wake_after("t", through).unwrap(),
        Some(seq)
    );
    assert_eq!(store.task_dispatch_wake_after("t", seq).unwrap(), None);
    assert!(
        store
            .due_task_cleanup("t", 6, "", |_| true)
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .due_task_cleanup("t", 6, "", |id| id != "step")
            .unwrap()
            .is_none()
    );
    // An armed sender changes nothing when nothing is left to clean: the
    // planned step finishes as done whatever effect it had reached.
    let armed = store.task_cleanup_step("step").unwrap();
    let closed = store.park_missing_task_repository(&armed, 7).unwrap();
    assert!(closed.value);
    assert_eq!(closed.events.len(), 1);
    let row: (String, String, i64) = store
        .connection
        .query_row(
            "SELECT state,outcome,sender_armed FROM integration_steps WHERE id='step'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(row.0, "done");
    assert_eq!(row.1, "worktree_and_repository_absent");
    assert_eq!(row.2, 0);
    let phase: String = store
        .connection
        .query_row(
            "SELECT phase FROM workspaces WHERE id='task:a'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(phase, "removed");
    // A finished step is never driven again.
    assert!(!store.park_missing_task_repository(&armed, 8).unwrap().value);
    assert!(
        store
            .due_task_cleanup("t", 8, "", |_| true)
            .unwrap()
            .is_none()
    );
    // A separate recovery owns its post-exit wait, but not another
    // operation's failure or a failure of the recovery dispatch itself.
    store
        .connection
        .execute_batch(
            r#"UPDATE tasks SET status='cancelled',
           counters=json_set(counters,'$.waits.task-custody:a',
             json('{"value":{"reason":"task_custody_unproven","next_at_ms":null}}')) WHERE id='t';
           UPDATE task_runtime_intents SET reason='{"wait":{"owner_wait":true,"retry_at_ms":8,
             "recover_start":true,"failures":1,"detail":"missing journal"}}' WHERE op_id='start';"#,
        )
        .unwrap();
    let parked = ("runtime", "start", None);
    assert!(
        store
            .prepare_task_dispatch_wait("t", &[parked])
            .unwrap()
            .is_none()
    );
    let mixed = store
        .prepare_task_dispatch_wait("t", &[parked, ("runtime", "other", None)])
        .unwrap()
        .unwrap();
    assert_eq!(
        mixed.reason,
        "Swarm could not confirm progress on the agent operation"
    );
    assert!(
        store
            .prepare_task_dispatch_wait("t", &[("runtime", "start", Some("failed"))])
            .unwrap()
            .is_some()
    );
    drop(store);
    std::fs::remove_file(path).unwrap();
}

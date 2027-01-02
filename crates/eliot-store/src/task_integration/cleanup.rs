//! A released Task Workspace stays ready until Git cleanup succeeds.

use super::*;
use crate::task_attempts::task_workspace_cleanups;
use eliot_core::api::{
    OwnerWait, TaskGateDecisionRequest, TaskGateState, TaskGateSubject, TaskGateView,
};

impl Store {
    pub fn due_task_cleanup(
        &self,
        task: &str,
        accept: impl Fn(&str) -> bool,
    ) -> Result<Option<CommandScope>> {
        self.ensure_committed_reads()?;
        let mut query = db!(self.connection.prepare_cached(&format!(
            "SELECT id,scope_json FROM ({}) WHERE task_id=?1 ORDER BY id",
            task_workspace_cleanups()
        )));
        let mut rows = db!(query.query([task]));
        while let Some(row) = db!(rows.next()) {
            if accept(&db!(row.get::<_, String>(0))) {
                return decode_step(&db!(row.get::<_, String>(1))).map(Some);
            }
        }
        Ok(None)
    }

    pub fn released_task_workspace(&self, scope: &CommandScope) -> Result<TaskWorkspaceCustody> {
        if self
            .due_task_cleanup(&scope.task, |id| id == scope.attempt_id)?
            .as_ref()
            != Some(scope)
            || !self.task_writer_stopped(&scope.attempt_id)?
        {
            return Err(stale("Task Workspace is still in use"));
        }
        let workspace = self
            .task_workspace_custody(scope)?
            .ok_or_else(|| stale("Missing Task Workspace"))?;
        if !workspace.ready {
            // Only the old publication belongs to this Attempt, not the checkout.
            return Ok(workspace);
        }
        let path = &workspace
            .preparation
            .as_ref()
            .ok_or_else(|| stale("Missing checkout"))?
            .worktree_path;
        crate::work_truth::require_workspace_agents_idle(&self.connection, path, None)?;
        if self.has_open_git_sources_within(path)? {
            return Err(Error::new(
                ErrorCode::AgentNotQuiescent,
                "A Git source in the Task Workspace is still open",
            ));
        }
        Ok(workspace)
    }

    pub fn allow_task_branch_removal(
        &mut self,
        scope: &CommandScope,
        reference: Option<&str>,
        tip: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        self.task_write(|tx| {
            let (revision, workflow) = accepted_task_workflow(tx)?;
            let task = task_summary(tx, &scope.task)?;
            if workflow.gate.cleanup == "auto" || task.r#gen > scope.r#gen {
                return Ok(Change::without_events(true));
            }
            let subject = TaskGateSubject::Cleanup {
                workspace_id: scope.attempt_id.clone(),
                archive_ref: reference.map(str::to_owned),
                archive_oid: tip.to_owned(),
            };
            if let Some(gate) = task_cleanup_gate_on(tx, &scope.task, Some(&scope.attempt_id))?
                && gate.subject == subject {
                return Ok(Change::without_events(gate.state == TaskGateState::Approved));
            }
            let gate = crate::tasks::open_task_gate_on(tx, &task, revision, subject)?;
            db!(tx.execute(
                "UPDATE workspaces SET outcome=json_set(coalesce(outcome,'{}'),'$.cleanup_gate',json(?2))
                 WHERE id=(SELECT workspace_id FROM task_attempts WHERE attempt_id=?1)",
                params![scope.attempt_id, encode_json(&gate)?]));
            let wait = OwnerWait {
                reason: "task_cleanup_gate".into(),
                next_step: "Swarm will wait before deleting the branch.".into(),
                next_at_ms: None,
                owner_action: Some("Approve removal or keep the branch.".into()),
            };
            crate::tasks::sync_task_notice_tx(tx, &wait_key(scope), Some(&wait), now)?;
            Ok(Change {value:false,events:vec![crate::tasks::task_gate_event(tx,&gate,"task.gate_opened",now)?]})
        })
    }

    pub fn finish_task_cleanup(
        &mut self,
        scope: &CommandScope,
        failure: Option<&Error>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let key = wait_key(scope);
            let kind = if let Some(error) = failure {
                let dirty = error.code == ErrorCode::Dirty;
                let wait = OwnerWait {
                    reason: if dirty { "task_cleanup_dirty_workspace".into() } else { format!("task_cleanup_{}",error.code.as_str()) },
                    next_step: if error.code == ErrorCode::Busy {
                        format!("{}. Swarm will retry on the next cleanup pass.", error.message)
                    } else {format!("{}. Swarm will retry on Task change or daemon start.", error.message)},
                    next_at_ms: None,
                    owner_action: dirty.then(|| "Keep or discard the uncommitted files.".into()),
                };
                let previous: Option<String> = db!(tx.query_row(
                    "SELECT json_extract(counters,'$.waits.'||?2||'.value') FROM tasks WHERE id=?1",
                    params![scope.task,key],|row|row.get(0)));
                if previous == Some(encode_json(&wait)?) { return Ok(Vec::new()); }
                crate::tasks::sync_task_notice_tx(tx, &key, Some(&wait), now)?;
                "task.workspace_cleanup_wait"
            } else {
                crate::workspace::settle_task_cleanup_workspace_tx(tx,scope,now)?;
                crate::tasks::sync_task_notice_tx(tx, &key, None, now)?;
                "task.workspace_removed"
            };
            Ok(vec![insert_task_event(tx,now,kind,&scope.task,
                json!({"task_id":scope.task,"workspace_id":scope.attempt_id,"reason":failure.map(|e|e.code.as_str())}))?])
        })
    }
}

fn wait_key(scope: &CommandScope) -> String {
    format!("task-cleanup:{}", scope.attempt_id)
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
    let raw:Option<String> = db!(conn.query_row(
        "SELECT json_extract(w.outcome,'$.cleanup_gate') AS gate
         FROM task_attempts a JOIN workspaces w ON w.id=a.workspace_id JOIN tasks t ON t.id=a.task_id
         WHERE t.id=?1 AND w.phase='ready' AND (?2 IS NULL OR a.attempt_id=?2)
           AND json_extract(gate,'$.workflow_rev')=?3 AND json_extract(gate,'$.rev')=t.rev
           AND json_extract(gate,'$.gen')=t.gen AND json_extract(gate,'$.policy_rev')=coalesce(t.policy_rev,0)
           AND json_extract(gate,'$.state') IN ('open','approved')
         ORDER BY json_extract(gate,'$.state')='open' DESC LIMIT 1",
        params![task,workspace,rev],|row|row.get(0)).optional());
    raw.as_deref().map(decode_step).transpose()
}

pub(super) fn decide_cleanup_gate_tx(
    tx: &Transaction<'_>,
    request: &TaskGateDecisionRequest,
    now: i64,
) -> Result<bool> {
    let attempt: Option<String> = db!(tx
        .query_row(
            "SELECT a.attempt_id FROM task_attempts a JOIN workspaces w ON w.id=a.workspace_id
         WHERE a.task_id=?1 AND json_extract(w.outcome,'$.cleanup_gate.id')=?2",
            params![request.task_id, request.gate_id],
            |row| row.get(0)
        )
        .optional());
    let Some(attempt) = attempt else {
        return Ok(false);
    };
    let gate = task_cleanup_gate_on(tx, &request.task_id, Some(&attempt))?
        .ok_or_else(crate::tasks::stale_task_gate)?;
    crate::tasks::require_open_task_gate(request, &gate)?;
    let state = if request.reject.is_some() {
        "rejected"
    } else {
        "approved"
    };
    db!(tx.execute(
        "UPDATE workspaces SET outcome=json_set(outcome,'$.cleanup_gate.state',?2)
         WHERE id=(SELECT workspace_id FROM task_attempts WHERE attempt_id=?1)",
        params![attempt, state]
    ));
    crate::tasks::sync_task_notice_tx(tx, &format!("task-cleanup:{attempt}"), None, now)?;
    Ok(true)
}

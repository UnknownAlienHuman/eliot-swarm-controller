//! Task controller wake projections over assignments and Agent state.
use super::*;
use crate::tasks::{
    PENDING_TASK_DONE, SUPERSEDED_CHECK_WRITER, TASK_DONE_DISPATCHABLE, TASK_DONE_DUE,
};
use std::collections::HashSet;

/// One projection, never authority to write. The selected Store operation
/// checks the current revision, eligibility and custody again on the writer.
pub enum TaskControllerAction {
    Plan,
    Replan,
    Provider,
    Infra,
    Retained(Box<(CommandScope, TaskAttempt)>),
    Replace(TaskClaimCandidate),
    Claim(TaskClaimCandidate),
    Manager(TaskClaimCandidate, bool),
    Aggregate(Box<crate::TaskAggregateReview>),
    Review,
    FailedTurn,
}

impl Store {
    pub const TASK_RECHECK_MS: i64 = 2_000;

    pub fn prepare_task_dispatch_wait(
        &self,
        task: &str,
        rows: &[(&str, &str, Option<&str>)],
    ) -> Result<Option<core::api::OwnerWait>> {
        self.ensure_committed_reads()?;
        let mut pending = Vec::new();
        for &(kind, id, failure) in rows {
            // A cleanup that waits on an Owner action already owns an
            // actionable, untimed wait. Do not advertise a second generic
            // dispatch failure for it.
            if kind == "cleanup" && failure.is_none() && db!(self.connection.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM integration_steps j JOIN tasks t ON t.id=j.task_id
                 JOIN task_custody_with_workspace c ON c.task_id=j.task_id AND c.gen=j.gen
                   AND c.attempt_id=json_extract(j.input,'$.scope.attempt_id')
                 WHERE j.id=?1 AND t.id=?2 AND j.kind='cleanup' AND j.state IN ('planned','unknown')
                   AND {CLEANUP_FACT_WAIT})"),
                params![id,task], |r| r.get::<_,bool>(0)
            )) {
                continue;
            }
            let step = match kind {
                "analysis" => "analysis",
                "cleanup" => "workspace cleanup",
                "result" => "result processing",
                "runtime" => "the agent operation",
                _ => "the next step",
            };
            let label = match failure {
                Some(detail) => format!("{step}: {detail}"),
                None => step.to_owned(),
            };
            if !pending.contains(&label) {
                pending.push(label);
            }
        }
        Ok((!pending.is_empty()).then(|| core::api::OwnerWait {
            reason: format!("Swarm could not confirm progress on {}", pending.join("; ")),
            next_step: "Swarm will check again when the task changes.".to_owned(),
            next_at_ms: None,
            owner_action: None,
        }))
    }

    pub fn sync_task_dispatch_wait(
        &mut self,
        task: &str,
        wait: Option<&core::api::OwnerWait>,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            crate::tasks::sync_task_notice_tx(tx, &format!("task-dispatch:{task}"), wait, now)
        })
    }

    pub fn task_dispatch_wait_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let mut statement = db!(self.connection.prepare_cached(
            "SELECT id FROM tasks WHERE json_extract(counters,'$.waits.task-dispatch:' || id) IS NOT NULL"
        ));
        let rows = db!(statement.query_map([], |row| row.get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    // Match task_event_key after broadcast lag. A post-exit turn receipt
    // need not have a companion Task event in its transaction. An unknown
    // turn end wakes the same way so a stuck reviewer is reconsidered.
    pub fn task_dispatch_wake_after(&self, task: &str, after: i64) -> Result<Option<i64>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT MAX(seq) FROM events WHERE seq>?1
             AND CASE
                  WHEN kind IN ('turn.completed') AND agent IS NULL THEN json_extract(data,'$.scope.task')
                  WHEN kind IN ('agent.failed','agent.lost','agent.stopped','agent.restart_resume_blocked',
                                'session.ended','turn.completed')
                    THEN (SELECT g.task_id FROM agents g WHERE g.id=events.agent AND g.generation=events.generation)
                  WHEN kind GLOB 'task.*' OR kind GLOB 'attempt.*' OR kind GLOB 'custody.*'
                  THEN COALESCE(json_extract(data,'$.task_id'),json_extract(data,'$.scope.task'),
                                json_extract(data,'$.start.task'))
             END=?2",
                params![after, task],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    pub fn task_controller_action(
        &self,
        task: &str,
        now: i64,
        admit: bool,
    ) -> Result<Option<TaskControllerAction>> {
        use TaskControllerAction as Action;
        self.ensure_committed_reads()?;
        let conn = &self.connection;
        let state = task_summary(conn, task)?;
        if pending_task_plan_on(conn, task)?.is_some() {
            return Ok(Some(Action::Plan));
        }
        if state.status == TaskStatus::Held {
            if state.plan_ready && self.needs_replan(task)? {
                return Ok(Some(Action::Replan));
            }
            let analyst_exit = state.held_reason.as_deref() == Some("analysis")
                && db!(conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                       WHERE t.id=?1 AND a.role='analyst' AND a.status IN ('stopped','lost'))",
                    [task], |row| row.get::<_, bool>(0),
                ));
            if analyst_exit
                || crate::tasks::task_infra_due_on(conn, task, now)?
                || tasks::repaired_on(conn, task)?
            {
                return Ok(Some(Action::Infra));
            }
        }
        if !admit {
            return Ok(None);
        }
        match (state.status, state.held_reason.as_deref()) {
            (TaskStatus::Running, _) => {
                Ok(failed_task_turn_on(conn, task)?.map(|_| Action::FailedTurn))
            }
            (TaskStatus::Ready, _) | (_, Some("gate:claim")) => {
                Ok(self.ready_direct_task(task)?.map(Action::Claim))
            }
            (_, Some("children")) if state.mode == TaskMode::Aggregate && !state.plan_ready => {
                Ok(self
                    .ready_task_manager(task, None)?
                    .map(|(task, owner)| Action::Manager(task, owner)))
            }
            (_, Some("blocked:route_missing" | "blocked:route_qualification"))
                if state.mode == TaskMode::Direct =>
            {
                Ok(providers::retained_route_wait_on(conn, task)?
                    .map(|intent| Action::Retained(Box::new(intent))))
            }
            (_, Some("provider" | "gate:replace_executor" | "analysis")) => {
                if let Some(task) = self.task_replacement_candidate(task)? {
                    return Ok(Some(Action::Replace(task)));
                }
                Ok((state.held_reason.as_deref() == Some("provider")).then_some(Action::Provider))
            }
            (TaskStatus::Review, _) | (_, Some("children")) => {
                if state.mode == TaskMode::Aggregate
                    && let Some(review) = self.task_aggregate_review_candidate(task)?
                {
                    return Ok(Some(Action::Aggregate(Box::new(review))));
                }
                Ok((state.status == TaskStatus::Review).then_some(Action::Review))
            }
            _ => Ok(None),
        }
    }

    pub fn recover_failed_task_turn(&mut self, task: &str, now: i64) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let Some((id, repeated)) = failed_task_turn_on(tx, task)? else {
                return Ok(Vec::new());
            };
            let scope = task_start_scope_on(tx, &id)?;
            let Some(attempt) = load_task_attempt_on(tx, task, id)? else {
                return Ok(Vec::new());
            };
            let binding = &attempt.route_binding;
            if let Some((route, _)) = provider_holds::task_route_hold_on(tx, binding)? {
                return providers::enter_task_provider_hold_tx(tx, &scope, &route, now);
            }
            if !repeated {
                request_input_tx(tx, &attempt.id,
                    "The turn failed or was interrupted. Check the workspace for completed work and continue the current Task.")?;
                return Ok(Vec::new());
            }
            let route = binding.scope()?;
            let mut events = provider_holds::record_route_failure_tx(
                tx, &route, core::ProviderRestrictionKind::Outage,
                core::ProviderHoldSource::from_code(&binding.harness, "repeated_turn_failure"),
                None, now, None,
            )?;
            events.extend(providers::enter_task_provider_hold_tx(tx, &scope, &route, now)?);
            Ok(events)
        })
    }

    /// Rebuild the controller's queue from committed facts, including pending
    /// work with a future deadline.
    pub fn task_controller_keys(&self, now: i64, cleanup_root: &str) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let ready = format!(
            "SELECT id AS task_id FROM tasks WHERE mode='direct' AND (status='ready'
               OR (status='held' AND held_reason IN ('gate:claim','provider','gate:replace_executor',
                   'blocked:route_missing','blocked:route_qualification')))
             UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
               WHERE t.status='review' AND (a.status IN ('parked','stopped')
                 OR (a.status='lost' AND a.native_work='confirmed_absent'))
             UNION SELECT t.id FROM tasks t WHERE {TASK_MANAGER_ELIGIBLE} AND t.plan_ready=0
               AND {TASK_MANAGER_AUTO_DUE}
             UNION SELECT t.id FROM tasks t JOIN task_analysis_subjects s ON s.task_id=t.id
               WHERE t.status='held' AND t.held_reason='analysis' AND s.closed_at IS NULL AND s.analyst_attempt_id IS NULL"
        );
        let sql = format!(
                "{ready}
                 UNION SELECT task_id FROM ({}) WHERE deadline<=?1
                 UNION SELECT task_id FROM task_attempts WHERE status IN ('starting','stopping','lost','running')
                 UNION SELECT task_id FROM ({TASK_WORKSPACE_CLEANUPS})
                 UNION SELECT t.id FROM tasks t
                      WHERE t.status='held' AND t.held_reason='children' AND t.plan_pending_id IS NOT NULL
                 UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                      WHERE t.held_reason='children' AND a.role='manager' AND a.status='running'
                 UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                      WHERE t.status='held' AND t.held_reason='analysis' AND a.role='analyst'
                        AND a.status IN ('stopped','lost')
                 ORDER BY task_id",
                crate::tasks::task_infra_retries()
            );
        let mut statement = self
            .connection
            .prepare_cached(&sql.replace(":cleanup_root", "?2"))
            .map_err(sql_error!())?;
        let mut rows = statement
            .query(params![now, cleanup_root])
            .map_err(sql_error!())?;
        let mut keys = Vec::new();
        while let Some(row) = rows.next().map_err(sql_error!())? {
            keys.push(row.get(0).map_err(sql_error!())?);
        }
        Ok(keys)
    }

    /// A lease change can invalidate a pending plan's author. Automatic
    /// manager admission still requires the workflow and closed custody.
    pub fn task_assignment_keys(&self, projects: &HashSet<String>) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let mut query = db!(self.connection.prepare_cached(&format!(
            "SELECT t.id FROM tasks t WHERE t.project_id IN (SELECT value FROM json_each(?1))
             AND (t.plan_pending_id IS NOT NULL OR
               ({TASK_MANAGER_ELIGIBLE} AND t.plan_ready=0 AND {TASK_MANAGER_AUTO_DUE}))"
        )));
        let keys = db!(query.query_map([encode_json(projects)?], |row| row.get(0)));
        keys.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    /// Rebuild timers on boot or lag. Normal completions rearm just their own key.
    /// Reading never consumes an intent. Only a fenced Store transition does.
    pub fn task_controller_deadlines(
        &self,
        now: i64,
        in_flight: &std::collections::HashMap<String, bool>,
        task: Option<&str>,
        suppressed: &[(String, &str, String)],
        cleanup_root: &str,
    ) -> Result<Vec<(Option<String>, i64)>> {
        self.ensure_committed_reads()?;
        // Use equality (rather than an optional OR) so SQLite seeks the Task
        // before joining its latest receipt and expanding the blocker array.
        let claim_filter = if task.is_some() { "AND t.id=?3" } else { "" };
        let key_filter = if task.is_some() {
            "WHERE task_id=?3"
        } else {
            ""
        };
        let mut statement = self.connection.prepare_cached(
            &format!("WITH
                claim_waits AS (
                    SELECT t.id AS task_id,r.created_at,b.value AS blocker FROM tasks t
                    JOIN task_admissions r ON r.id=(SELECT id FROM task_admissions
                      WHERE task_id=t.id AND method='task.claim' ORDER BY created_at DESC,id DESC LIMIT 1)
                    JOIN json_each(r.receipt,'$.claim_blockers') b
                    WHERE (t.status='ready' OR t.held_reason='gate:claim') AND t.mode='direct' {claim_filter}
                      AND json_extract(r.receipt,'$.task.rev')=t.rev
                         AND t.id NOT IN (SELECT key FROM json_each(?2))
                ),
                skipped AS (
                    SELECT json_extract(value,'$[0]') AS task_id,json_extract(value,'$[1]') AS kind,
                           json_extract(value,'$[2]') AS op_id FROM json_each(?4)
                ),
                deadlines(task_id,deadline) AS (
                    SELECT task_id,json_extract(blocker,'$.retry_at_ms') FROM claim_waits
                      WHERE json_extract(blocker,'$.retry_at_ms')>created_at
                    UNION ALL SELECT t.id,json_extract(t.counters,'$.manager_wait.value.next_at_ms')
                      FROM tasks t WHERE {TASK_MANAGER_ELIGIBLE} AND t.plan_ready=0 AND {TASK_MANAGER_AUTO_DUE}
                        AND json_extract(t.counters,'$.manager_wait.value.next_at_ms') IS NOT NULL {claim_filter}
                    UNION ALL SELECT t.id,json_extract(t.counters,'$.wait.value.next_at_ms') FROM tasks t
                      WHERE (t.status='review' OR (t.status='held' AND t.held_reason='analysis')) {claim_filter}
                        AND json_extract(t.counters,'$.wait.value.reason')='role_route'
                        AND json_extract(t.counters,'$.wait.value.next_at_ms') IS NOT NULL
                    UNION ALL SELECT t.id,{TASK_DONE_DUE} {PENDING_TASK_DONE} {TASK_DONE_DISPATCHABLE} {claim_filter}
                       AND t.id NOT IN (SELECT key FROM json_each(?2))
                       AND (t.id,json_extract(e.data,'$.scope.op_id')) NOT IN (SELECT task_id,op_id FROM skipped WHERE kind='result')
                    UNION ALL SELECT t.id,json_extract(w.value,'$.value.next_at_ms')
                      FROM tasks t JOIN json_each(t.counters,'$.waits') w
                      JOIN check_runs c ON c.id=substr(w.key,length('task-check:')+1) AND c.task_id=t.id
                      WHERE w.key GLOB 'task-check:*' {claim_filter}
                        AND json_extract(w.value,'$.value.next_at_ms') IS NOT NULL
                        AND ((t.status='checking' AND c.rev=t.rev AND c.gen=t.gen
                          AND c.status IN ('queued','running')
                          AND c.id IN (SELECT value FROM json_each(t.result,'$.check_run_ids')))
                          OR EXISTS(SELECT 1 {SUPERSEDED_CHECK_WRITER} AND r.id=c.id))
                        AND t.id NOT IN (SELECT key FROM json_each(?2))
                        AND (t.id,c.id) NOT IN (SELECT task_id,op_id FROM skipped WHERE kind='result')
                    UNION ALL SELECT task_id,deadline FROM ({})
                       WHERE task_id NOT IN (SELECT key FROM json_each(?2))
                    UNION ALL SELECT task_id,deadline FROM ({TASK_WORKSPACE_CLEANUPS})
                      WHERE task_id NOT IN (SELECT key FROM json_each(?2))
                      AND (task_id,COALESCE(id,json_extract(scope_json,'$.op_id'))) NOT IN
                          (SELECT task_id,op_id FROM skipped WHERE kind='cleanup')
                )
                SELECT task_id,MIN(deadline) AS due_at FROM deadlines
                {key_filter}
                GROUP BY task_id
                UNION ALL SELECT NULL,MIN(deadline) FROM ({}) {key_filter} HAVING COUNT(*)>0",
                crate::tasks::task_infra_retries(), Self::publication_deadlines())
            .replace(":cleanup_root", "?5")
        ).map_err(sql_error!())?;
        let mut rows = statement
            .query(params![
                now,
                encode_json(in_flight)?,
                task,
                encode_json(&suppressed)?,
                cleanup_root,
            ])
            .map_err(sql_error!())?;
        let mut deadlines = Vec::new();
        while let Some(row) = rows.next().map_err(sql_error!())? {
            deadlines.push((db!(row.get(0)), db!(row.get(1))));
        }
        Ok(deadlines)
    }
}

// A lost or refused SEND may never acquire a turn. Do not send another
// continuation to that session. Otherwise a successful turn breaks the streak.
fn failed_task_turn_on(conn: &Connection, task: &str) -> Result<Option<(String, bool)>> {
    let mut statement = db!(conn.prepare_cached(
        "SELECT a.attempt_id,coalesce(u.outcome IN ('failure','interrupted'),0),
           coalesce((SELECT s.turn_id IS NULL AND s.state IN ('rejected','failed','interrupted')
                       AND s.updated_at >= coalesce(u.completed_at,0)
                     FROM commands s WHERE s.target=g.id AND s.generation=g.generation AND s.verb='send'
                     ORDER BY s.created_at DESC,s.rowid DESC LIMIT 1),0)
         FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
         JOIN agents g ON g.attempt_id=a.attempt_id
         LEFT JOIN turns u ON u.agent=g.id AND u.generation=g.generation
         WHERE t.id=?1 AND t.status='running' AND a.status='running' AND a.role='executor'
           AND a.start_text IS NULL AND g.state='idle' AND g.active_turn IS NULL
           AND g.native_wake_interrupted_generation IS NOT g.generation
           AND NOT EXISTS (SELECT 1 FROM commands c WHERE c.target=g.id AND c.generation=g.generation
               AND c.verb IN ('send','steer','interrupt','stop','resume')
               AND c.state IN ('accepted','queued','dispatched'))
         ORDER BY u.insertion_seq DESC LIMIT 2"
    ));
    let mut rows = db!(statement.query([task]));
    let Some(last) = db!(rows.next()) else {
        return Ok(None);
    };
    let refused = db!(last.get::<_, bool>(2));
    if !(refused || db!(last.get::<_, bool>(1))) || detector::pending_done(conn, task)? {
        return Ok(None);
    }
    let attempt = db!(last.get(0));
    let repeated = refused
        || match db!(rows.next()) {
            Some(previous) => db!(previous.get(1)),
            None => false,
        };
    Ok(Some((attempt, repeated)))
}

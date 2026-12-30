//! Committed Task controller wake projections.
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
    Infra,
    AuxReport,
    Retained(Box<TaskRuntimeIntent>),
    Replace(TaskClaimCandidate),
    Claim(TaskClaimCandidate),
    Manager(TaskClaimCandidate, bool),
    Aggregate(Box<crate::TaskAggregateReview>),
    Review,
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
            // An exact operation can already own an actionable custody or
            // cleanup wait. Do not advertise an additional dispatch failure.
            if kind == "runtime" && failure.is_none() && db!(self.connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_runtime_intents i JOIN tasks t
                    ON t.id=i.task_id AND t.gen=i.gen AND t.current_attempt_id=i.attempt_id
                 WHERE i.op_id=?1 AND i.task_id=?2 AND t.status='cancelled'
                   AND ((i.kind='start' AND i.state='applied') OR (i.kind='stop' AND i.state='unknown'))
                   AND CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.wait.owner_wait') IS 1 END
                   AND json_extract(t.counters,'$.waits.task-custody:' ||
                       i.attempt_id || '.value.reason')='task_custody_unproven')",
                params![id,task], |r| r.get::<_,bool>(0)
            )) {
                continue;
            }
            // A cleanup that waits on an Owner action already owns an
            // actionable, untimed wait. Do not advertise a second generic
            // dispatch failure for it.
            if kind == "cleanup" && failure.is_none() && db!(self.connection.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM integration_steps j JOIN tasks t ON t.id=j.task_id
                 JOIN task_attempt_custody c ON c.task_id=j.task_id AND c.gen=j.gen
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
                "infra_probe" => "the recovery check",
                "result" => "result processing",
                "runtime" => "the agent operation",
                "steer" => "message delivery",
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
                  WHEN kind IN ('turn.completed','turn.unknown') AND agent IS NULL THEN json_extract(data,'$.scope.task')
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
            if analyst_exit || crate::tasks::task_infra_due_on(conn, task, now)? {
                return Ok(Some(Action::Infra));
            }
            if matches!(state.held_reason.as_deref(), Some("analysis" | "children"))
                && detector::pending_aux_report_on(conn, task)?.is_some()
            {
                return Ok(Some(Action::AuxReport));
            }
        }
        if !admit {
            return Ok(None);
        }
        match (state.status, state.held_reason.as_deref()) {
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
                Ok(self
                    .retained_route_candidate(task)?
                    .map(|intent| Action::Retained(Box::new(intent))))
            }
            (_, Some("provider" | "gate:replace_executor" | "analysis")) => {
                Ok(self.task_replacement_candidate(task)?.map(Action::Replace))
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
             UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
               JOIN task_attempt_custody c ON c.task_id=t.id AND c.gen=t.gen AND c.attempt_id=a.attempt_id
               WHERE t.status='review' AND a.role='reviewer' AND a.status='running'
                 AND NOT EXISTS (SELECT 1 FROM task_runtime_intents i WHERE i.task_id=t.id AND i.gen=t.gen
                   AND i.attempt_id=a.attempt_id AND i.kind='stop')
                 AND c.turn_id IS NOT NULL AND EXISTS (SELECT 1 FROM events e WHERE e.task_id=t.id
                   AND e.task_gen=t.gen AND e.attempt_id=a.attempt_id AND e.kind='turn.unknown'
                   AND json_extract(e.data,'$.turn_id')=c.turn_id
                   AND json_extract(e.data,'$.reason')='native_terminal_unconfirmed')
             UNION SELECT t.id FROM tasks t WHERE {TASK_MANAGER_ELIGIBLE} AND t.plan_ready=0
               AND {TASK_MANAGER_AUTO_DUE}
             UNION SELECT t.id FROM tasks t JOIN task_analysis_subjects s ON s.task_id=t.id
               WHERE t.status='held' AND t.held_reason='analysis' AND s.closed_at IS NULL AND s.analyst_attempt_id IS NULL"
        );
        let sql = format!(
                "{TASK_RUNTIME_DISPATCH}
                 {ready}
                 UNION SELECT task_id FROM ({}) WHERE deadline<=?1
                 UNION SELECT task_id FROM dispatch
                 UNION SELECT task_id FROM task_detector_steers WHERE state IN ('planned','sending','unknown')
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
            .prepare_cached(&sql.replace(":cleanup_root", "?4"))
            .map_err(sql_error!())?;
        let mut rows = statement
            .query(params![now, "{}", Option::<&str>::None, cleanup_root])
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
        let keys = db!(query.query_map([encode_runtime_json(projects)?], |row| row.get(0)));
        keys.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    /// Direct claims persist every rejected route, including fallback Accounts.
    /// Match the latest receipt at this revision, never a historical blocker.
    pub fn task_dependency_keys(
        &self,
        accounts: &HashSet<String>,
        holds: &HashSet<String>,
        completed: &HashSet<String>,
        disk_reclaimed: bool,
    ) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let mut query = db!(self.connection.prepare_cached(
            "SELECT t.id FROM tasks t JOIN task_admissions r ON r.id=(
                SELECT id FROM task_admissions WHERE task_id=t.id AND method='task.claim'
                ORDER BY created_at DESC,id DESC LIMIT 1)
             WHERE t.mode='direct' AND (t.status='ready' OR t.held_reason='gate:claim')
               AND json_extract(r.receipt,'$.task.rev')=t.rev
               AND EXISTS (SELECT 1 FROM json_each(r.receipt,'$.claim_blockers') b
                 -- Disk reserve has a retry time but no blocking IDs.
                 LEFT JOIN json_each(b.value,'$.blocking_ids') id ON true
                 WHERE CASE json_extract(b.value,'$.reason')
                   WHEN 'disk_reserve' THEN ?4
                   WHEN 'capacity' THEN id.value IN (SELECT value FROM json_each(?1))
                   WHEN 'hold' THEN id.value IN (SELECT value FROM json_each(?2))
                   WHEN 'dependencies' THEN id.value IN (SELECT value FROM json_each(?3))
                 END)
             UNION SELECT t.id FROM tasks t JOIN json_each(t.depends) d
               WHERE json_array_length(?3)>0 AND t.mode='aggregate' AND t.held_reason='children' AND t.plan_ready
                 AND d.value IN (SELECT value FROM json_each(?3))"
        ));
        let rows = db!(query.query_map(
            params![
                encode_runtime_json(accounts)?,
                encode_runtime_json(holds)?,
                encode_runtime_json(completed)?,
                disk_reclaimed,
            ],
            |row| row.get(0)
        ));
        let mut keys = db!(rows.collect::<rusqlite::Result<Vec<String>>>());
        if !accounts.is_empty() || !holds.is_empty() || !completed.is_empty() {
            self.append_retained_waiters(accounts, holds, completed, &mut keys)?;
        }
        if accounts.is_empty() && holds.is_empty() {
            return Ok(keys);
        }

        // Auxiliary admissions and replacements have no complete blocker receipt.
        // Resolve the changed routes once, then use the same project restrictions
        // and fallback selection as admission, without acquiring the writer.
        let accepted = self.routes_definition()?;
        let routes = accepted.definition.map(|d| d.route).unwrap_or_default();
        let mut changed = HashSet::new();
        let mut independent = HashSet::new();
        for route in &routes {
            // A route Hold carries an opaque scope. Re-evaluate potential
            // candidates; admission checks the exact resolved binding.
            if !accounts.contains(&route.account) && holds.is_empty() {
                continue;
            }
            if route.has_task_model() {
                independent.insert((route.process_profile_id().to_owned(), route.model.clone()));
            }
            changed.insert(route.id.clone());
        }
        if changed.is_empty() {
            return Ok(keys);
        }
        // Manager admission follows its whole route list. Only a parked
        // executor can resume an existing session on its original route.
        let mut query = db!(self.connection.prepare_cached(&format!(
            "SELECT t.id,t.project_id,1 AS manager,t.current_attempt_id IS NOT NULL,
               (SELECT p.profiles FROM project_registrations p WHERE p.id=t.project_id) FROM tasks t
               WHERE {TASK_MANAGER_ELIGIBLE} AND t.plan_ready=0 AND {TASK_MANAGER_AUTO_DUE}
             UNION ALL SELECT t.id,t.project_id,0,0,
               (SELECT p.profiles FROM project_registrations p WHERE p.id=t.project_id) FROM tasks t
               WHERE t.mode='direct' AND t.held_reason IN ('provider','gate:replace_executor')"
        )));
        let mut initial_matches = std::collections::HashMap::new();
        let matches_changed = |candidates: Vec<(i64, eliot_core::api::RouteDefinition)>| {
            candidates
                .iter()
                .any(|(_, route)| changed.contains(&route.id))
        };
        // Every resolution below keeps only routes the Task project admits,
        // so a project that admits none of the changed routes can never
        // match. Filter on that restriction once per project, before any
        // per-Task route resolution.
        let mut project_admits: std::collections::HashMap<String, bool> =
            std::collections::HashMap::new();
        let mut rows = db!(query.query([]));
        while let Some(row) = db!(rows.next()) {
            let task: String = db!(row.get(0));
            let project: String = db!(row.get(1));
            let admits = match project_admits.entry(project.clone()) {
                std::collections::hash_map::Entry::Occupied(hit) => *hit.get(),
                std::collections::hash_map::Entry::Vacant(miss) => {
                    let raw: Option<String> = db!(row.get(4));
                    let profiles = raw
                        .map(|raw| decode_runtime_json::<Vec<String>>(&raw))
                        .transpose()?
                        .unwrap_or_default();
                    *miss.insert(routes.iter().any(|route| {
                        changed.contains(&route.id)
                            && super::super::admission_gate::eligible_executor_route(
                                route, &profiles,
                            )
                    }))
                }
            };
            if !admits {
                continue;
            }
            let matches = if !db!(row.get::<_, bool>(2)) {
                matches_changed(self.select_task_executor_routes(&task, &project)?)
            } else if db!(row.get::<_, bool>(3))
                && let Some(candidates) =
                    Self::manager_fallback_routes_on(&self.connection, &task, &project)?
            {
                matches_changed(candidates)
            } else {
                use std::collections::hash_map::Entry;
                match initial_matches.entry(project) {
                    Entry::Occupied(hit) => *hit.get(),
                    Entry::Vacant(miss) => {
                        let candidates = super::super::admission_gate::initial_manager_routes_on(
                            &self.connection,
                            miss.key(),
                        )?;
                        *miss.insert(matches_changed(candidates))
                    }
                }
            };
            if matches {
                keys.push(task);
            }
        }
        if !independent.is_empty() {
            self.append_independent_waiters(&independent, &mut keys)?;
        }
        Ok(keys)
    }

    // Retained sessions have no claim receipt for the refused Start. Match
    // their frozen identity, including route Holds on older profile revisions.
    fn append_retained_waiters(
        &self,
        accounts: &HashSet<String>,
        holds: &HashSet<String>,
        completed: &HashSet<String>,
        keys: &mut Vec<String>,
    ) -> Result<()> {
        let mut query = db!(self.connection.prepare_cached(
            "SELECT t.id,a.route_binding_json,
                EXISTS(SELECT 1 FROM json_each(t.depends) d WHERE d.value IN (SELECT value FROM json_each(?3)))
             FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id AND a.task_id=t.id
             WHERE t.mode='direct' AND t.status='held' AND a.role='executor' AND a.status='parked'
               AND t.held_reason IN ('blocked:route_missing','blocked:route_qualification')
               AND (?2 OR json_extract(a.route_binding_json,'$.account_id') IN (SELECT value FROM json_each(?1))
                    OR EXISTS(SELECT 1 FROM json_each(t.depends) d WHERE d.value IN (SELECT value FROM json_each(?3))))"
        ));
        let mut rows = db!(query.query(params![
            encode_runtime_json(accounts)?,
            !holds.is_empty(),
            encode_runtime_json(completed)?
        ]));
        while let Some(row) = db!(rows.next()) {
            let task: String = db!(row.get(0));
            let binding: AcceptedRouteBinding = decode_runtime_json(&db!(row.get::<_, String>(1)))?;
            let changed = db!(row.get::<_, bool>(2))
                || accounts.contains(&binding.account_id)
                || holds.contains(&AcceptedRouteBinding::account_scope(&binding.account_id))
                || (!holds.is_empty() && holds.contains(&binding.scope()?));
            if changed && self.retained_route_candidate(&task)?.is_some() {
                keys.push(task);
            }
        }
        Ok(())
    }

    fn append_independent_waiters(
        &self,
        independent: &HashSet<(String, String)>,
        keys: &mut Vec<String>,
    ) -> Result<()> {
        // Compare against the author of the frozen result or analysis packet,
        // never the last failed reviewer. Aggregate report admission uses the
        // current workflow. Other verdicts use the Task's pinned revision.
        let mut query = db!(self.connection.prepare_cached(
            "WITH changed_routes(profile,model) AS (
               SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]') FROM json_each(?1)
             ), waiters(task_id,author_id,aggregate_report) AS (
               SELECT t.id,COALESCE(json_extract(t.result,'$.scope.attempt_id'),t.split_by_attempt_id),0
               FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
               WHERE t.status='review' AND (a.status IN ('parked','stopped')
                  OR (a.status='lost' AND a.native_work='confirmed_absent'))
               UNION ALL SELECT t.id,s.executor_attempt_id,0
               FROM tasks t JOIN task_analysis_subjects s ON s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
               WHERE t.status='held' AND t.held_reason='analysis' AND s.closed_at IS NULL AND s.analyst_attempt_id IS NULL
               UNION ALL SELECT t.id,t.split_by_attempt_id,1 FROM tasks t
               WHERE t.mode='aggregate' AND t.kind='report' AND t.plan_ready AND t.plan_pending_id IS NULL
                 AND t.current_attempt_id IS NULL AND (t.status='review' OR t.held_reason='children')
             )
             SELECT t.id,w.aggregate_report FROM waiters w JOIN tasks t ON t.id=w.task_id
             JOIN task_attempts author ON author.task_id=t.id AND author.attempt_id=w.author_id
             JOIN project_registrations p ON p.id=t.project_id
             JOIN accepted_definitions policy ON policy.kind='workflow' AND policy.revision=CASE
               WHEN w.aggregate_report THEN (SELECT MAX(revision) FROM accepted_definitions WHERE kind='workflow')
               ELSE COALESCE(t.workflow_rev,t.creation_workflow_rev) END
             WHERE EXISTS (SELECT 1 FROM changed_routes route
               WHERE (json_array_length(p.profiles)=0 OR route.profile IN (SELECT value FROM json_each(p.profiles)))
                 AND (json_extract(policy.definition,'$.review.independence') IS NOT 'require'
                   OR route.model<>json_extract(author.route_binding_json,'$.model')))"
        ));
        let mut rows = db!(query.query([encode_runtime_json(independent)?]));
        while let Some(row) = db!(rows.next()) {
            let task: String = db!(row.get(0));
            if !db!(row.get::<_, bool>(1)) || self.task_aggregate_review_candidate(&task)?.is_some()
            {
                keys.push(task);
            }
        }
        Ok(())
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
            &format!("{TASK_RUNTIME_DISPATCH},
                infra_probes AS ({TASK_INFRA_PROBES}),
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
                    UNION ALL SELECT w.task_id,COALESCE(h.retry_after,h.next_probe_at)
                      FROM claim_waits w
                      JOIN json_each(w.blocker,'$.blocking_ids') ids
                      JOIN provider_holds h ON h.scope=ids.value
                      WHERE json_extract(w.blocker,'$.reason')='hold' AND h.state='held'
                        AND COALESCE(h.retry_after,h.next_probe_at)>w.created_at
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
                    UNION ALL SELECT task_id,deadline FROM (SELECT * FROM dispatch {key_filter}) WHERE
                       (control OR task_id NOT IN (SELECT key FROM json_each(?2)))
                       AND (task_id,op_id) NOT IN (SELECT task_id,op_id FROM skipped WHERE kind='runtime')
                    UNION ALL SELECT task_id,deadline FROM infra_probes WHERE closed AND deadline IS NOT NULL
                       AND task_id NOT IN (SELECT key FROM json_each(?2))
                       AND (task_id,json_extract(scope_json,'$.op_id')) NOT IN (SELECT task_id,op_id FROM skipped WHERE kind='infra_probe')
                    UNION ALL SELECT task_id,deadline FROM ({})
                       WHERE task_id NOT IN (SELECT key FROM json_each(?2))
                    UNION ALL SELECT task_id,deadline FROM ({}) WHERE task_id NOT IN (SELECT key FROM json_each(?2) WHERE value)
                       AND (task_id,op_id) NOT IN (SELECT task_id,op_id FROM skipped WHERE kind='steer')
                    UNION ALL SELECT task_id,deadline FROM ({TASK_WORKSPACE_CLEANUPS})
                      WHERE task_id NOT IN (SELECT key FROM json_each(?2))
                      AND (task_id,COALESCE(id,json_extract(scope_json,'$.op_id'))) NOT IN
                          (SELECT task_id,op_id FROM skipped WHERE kind='cleanup')
                )
                SELECT task_id,MIN(deadline) AS due_at FROM deadlines
                {key_filter}
                GROUP BY task_id
                UNION ALL SELECT NULL,MIN(deadline) FROM ({}) {key_filter} HAVING COUNT(*)>0",
                crate::tasks::task_infra_retries(), detector::task_detector_steer_dispatch_sql(), Self::publication_deadlines())
            .replace(":cleanup_root", "?5")
        ).map_err(sql_error!())?;
        let mut rows = statement
            .query(params![
                now,
                encode_runtime_json(in_flight)?,
                task,
                encode_runtime_json(&suppressed)?,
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

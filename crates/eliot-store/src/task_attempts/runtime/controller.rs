//! Committed Task controller wake projections.
use super::*;

impl Store {
    pub fn prepare_task_dispatch_wait(
        task: &str,
        rows: &[(&str, &str)],
    ) -> Option<core::api::OwnerWait> {
        (!rows.is_empty()).then(|| core::api::OwnerWait {
            reason: format!(
                "Task {task} dispatched without effect: {}",
                rows.iter()
                    .map(|(kind, id)| format!("kind={kind} op_id={id}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            next_step: "Swarm will recheck these operations on the next Store event for this Task."
                .to_owned(),
            next_at_ms: None,
            owner_action: None,
        })
    }

    pub fn sync_task_dispatch_wait(
        &mut self,
        task: &str,
        wait: Option<&core::api::OwnerWait>,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            crate::coordination::sync_owner_wait_tx(tx, &format!("task-dispatch:{task}"), wait, now)
        })
    }

    pub fn task_dispatch_wait_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let mut statement = db!(self.connection.prepare_cached(
            "SELECT substr(thread,length('task-dispatch:')+1) FROM messages
             WHERE recipient=0 AND owner_wait_closed_at IS NULL AND thread GLOB 'task-dispatch:*'"
        ));
        let rows = db!(statement.query_map([], |row| row.get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    // Recover a missed keyed wake after broadcast lag. A configuration
    // rebuild or a Store event for another Task cannot release a dispatch.
    pub fn task_dispatch_wake_after(&self, task: &str, after: i64) -> Result<Option<i64>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT MAX(seq) FROM events WHERE seq>?1
             AND (kind GLOB 'task.*' OR kind GLOB 'attempt.*' OR kind GLOB 'custody.*')
             AND COALESCE(json_extract(data,'$.task_id'),json_extract(data,'$.scope.task'),
                          json_extract(data,'$.start.task'))=?2",
                params![after, task],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Rebuild the controller's queue from committed facts, including pending
    /// work with a future deadline. Shared wakes only need the ready set.
    pub fn task_controller_keys(&self, now: i64, ready_only: bool) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let ready = format!(
            "SELECT id AS task_id FROM tasks WHERE mode='direct' AND (status='ready' OR held_reason='gate:claim')
             UNION SELECT t.id FROM tasks t WHERE t.mode='direct' AND t.held_reason IN ('provider','gate:replace_executor','blocked:route_missing','blocked:route_qualification')
             UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
               WHERE t.status='review' AND (a.status IN ('parked','stopped')
                 OR (a.status='lost' AND a.native_work='confirmed_absent'))
             UNION SELECT t.id FROM tasks t WHERE {TASK_MANAGER_ELIGIBLE} AND t.plan_ready=0
               AND {TASK_MANAGER_AUTO_DUE}
             UNION SELECT t.id FROM tasks t JOIN task_analysis_subjects s ON s.task_id=t.id
               WHERE t.held_reason='analysis' AND s.closed_at IS NULL AND s.analyst_attempt_id IS NULL
                 AND COALESCE(json_extract(t.counters,'$.aux_restarts'),0)<3"
        );
        let sql = if ready_only {
            format!("{ready} ORDER BY task_id")
        } else {
            format!(
                "{TASK_RUNTIME_DISPATCH}
                 {ready}
                 UNION SELECT task_id FROM ({TASK_CLAIM_EXPIRATIONS})
                 UNION SELECT task_id FROM dispatch
                 UNION SELECT task_id FROM task_detector_steers WHERE state IN ('planned','sending','unknown')
                 UNION SELECT task_id FROM ({TASK_WORKSPACE_CLEANUPS})
                 UNION SELECT t.id FROM tasks t WHERE t.status='held'
                   AND ({LEGACY_LOCAL_INFRA_KIND}) IS NOT NULL
                   AND json_extract(t.counters,'$.infra_retry.rev') IS NOT t.rev
                 UNION SELECT t.id FROM tasks t
                      WHERE t.status='held' AND t.held_reason='children' AND t.plan_pending_id IS NOT NULL
                 UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                      WHERE t.held_reason='children' AND a.role='manager' AND a.status='running'
                 UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                      WHERE t.held_reason='analysis' AND a.role='analyst'
                        AND a.status IN ('stopped','lost')
                 ORDER BY task_id"
            )
        };
        let mut statement = self.connection.prepare_cached(&sql).map_err(sql_error!())?;
        let mut rows = if ready_only {
            statement.query([])
        } else {
            statement.query(params![now, "[]", Option::<&str>::None])
        }
        .map_err(sql_error!())?;
        let mut keys = Vec::new();
        while let Some(row) = rows.next().map_err(sql_error!())? {
            keys.push(row.get(0).map_err(sql_error!())?);
        }
        Ok(keys)
    }

    /// One wake per Task, plus the earliest future wake in the same snapshot.
    /// Reading never consumes an intent. Only a fenced Store transition does.
    pub fn task_controller_deadlines(
        &self,
        now: i64,
        in_flight: &std::collections::HashMap<String, bool>,
        queued_or_deferred: &std::collections::HashSet<String>,
        suppressed: &[(String, &str, String)],
    ) -> Result<(Vec<String>, Option<i64>)> {
        self.ensure_committed_reads()?;
        let mut statement = self.connection.prepare_cached(
            &format!("{TASK_RUNTIME_DISPATCH},
                infra_probes AS ({TASK_INFRA_PROBES}),
                local_infra_retries AS ({TASK_LOCAL_INFRA_RETRIES} AND NOT {INFRA_TASK_CUSTODY_OPEN}
                  AND (json_extract(t.counters,'$.infra_retry.kind')<>'integration' OR ({TASK_INTEGRATION_RETRY_READY}))),
                claim_waits AS (
                    SELECT t.id AS task_id,r.created_at,b.value AS blocker FROM tasks t
                    JOIN task_admissions r ON r.id=(SELECT id FROM task_admissions
                      WHERE task_id=t.id AND method='task.claim' ORDER BY created_at DESC,id DESC LIMIT 1)
                    JOIN json_each(r.receipt,'$.claim_blockers') b
                    WHERE (t.status='ready' OR t.held_reason='gate:claim') AND t.mode='direct'
                      AND json_extract(r.receipt,'$.task.rev')=t.rev
                         AND t.id NOT IN (SELECT key FROM json_each(?2))
                ),
                skipped AS (
                    SELECT json_extract(value,'$[0]') AS task_id,json_extract(value,'$[1]') AS kind,
                           json_extract(value,'$[2]') AS op_id FROM json_each(?5)
                ),
                deadlines AS (
                    SELECT task_id,deadline FROM ({TASK_CLAIM_EXPIRATIONS})
                    UNION ALL SELECT task_id,json_extract(blocker,'$.retry_at_ms') FROM claim_waits
                      WHERE json_extract(blocker,'$.retry_at_ms')>created_at
                    UNION ALL SELECT w.task_id,COALESCE(h.retry_after,h.next_probe_at)
                      FROM claim_waits w
                      JOIN json_each(w.blocker,'$.blocking_ids') ids
                      JOIN provider_holds h ON h.scope=ids.value
                      WHERE json_extract(w.blocker,'$.reason')='hold' AND h.state='held'
                        AND COALESCE(h.retry_after,h.next_probe_at)>w.created_at
                     UNION ALL SELECT task_id,deadline FROM dispatch WHERE
                       (control OR task_id NOT IN (SELECT key FROM json_each(?2)))
                       AND (task_id,op_id) NOT IN (SELECT task_id,op_id FROM skipped WHERE kind='runtime')
                    UNION ALL SELECT task_id,deadline FROM infra_probes WHERE closed AND deadline IS NOT NULL
                       AND task_id NOT IN (SELECT key FROM json_each(?2))
                       AND (task_id,json_extract(scope_json,'$.op_id')) NOT IN (SELECT task_id,op_id FROM skipped WHERE kind='infra_probe')
                    UNION ALL SELECT task_id,deadline FROM local_infra_retries
                       WHERE task_id NOT IN (SELECT key FROM json_each(?2))
                    UNION ALL SELECT t.id,rr.next_poll_at_ms {REMOTE_IMPORT_WORK}
                       AND t.id NOT IN (SELECT key FROM json_each(?2))
                       AND (t.id,rr.op_id) NOT IN (SELECT task_id,op_id FROM skipped WHERE kind='result')
                    UNION ALL SELECT task_id,deadline FROM ({}) WHERE task_id NOT IN (SELECT key FROM json_each(?2) WHERE value)
                       AND (task_id,op_id) NOT IN (SELECT task_id,op_id FROM skipped WHERE kind='steer')
                    UNION ALL SELECT task_id,deadline FROM ({TASK_WORKSPACE_CLEANUPS})
                      WHERE task_id NOT IN (SELECT key FROM json_each(?2))
                      AND (task_id,COALESCE(id,json_extract(scope_json,'$.op_id'))) NOT IN
                          (SELECT task_id,op_id FROM skipped WHERE kind='cleanup')
                )
                SELECT task_id,MIN(deadline) AS due_at FROM deadlines
                WHERE task_id NOT IN (SELECT value FROM json_each(?4))
                GROUP BY task_id ORDER BY due_at,task_id", detector::task_detector_steer_dispatch_sql())
        ).map_err(sql_error!())?;
        let mut rows = statement
            .query(params![
                now,
                encode_runtime_json(in_flight)?,
                Option::<&str>::None,
                encode_runtime_json(queued_or_deferred)?,
                encode_runtime_json(&suppressed)?
            ])
            .map_err(sql_error!())?;
        let mut due = Vec::new();
        while let Some(row) = rows.next().map_err(sql_error!())? {
            let at: i64 = row.get(1).map_err(sql_error!())?;
            if at > now {
                return Ok((due, Some(at)));
            }
            due.push(row.get(0).map_err(sql_error!())?);
        }
        Ok((due, None))
    }
}

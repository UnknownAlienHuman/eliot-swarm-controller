use super::*;

pub(crate) struct TaskStateWait {
    pub reason: String,
    pub saved: Option<String>,
    pub manager: bool,
    pub since_ms: i64,
}

pub(crate) struct TaskOwnerWaitRow {
    pub task_id: String,
    pub project_id: String,
    pub rev: i64,
    pub status: TaskStatus,
    pub claim_reason: Option<ClaimBlockerReason>,
    pub blocking_ids: Vec<String>,
    pub retry_at_ms: Option<i64>,
    pub detail: Option<String>,
    pub transition_key: Option<String>,
    pub changed_at_ms: i64,
    pub next_step: String,
    pub owner_action: Option<String>,
    pub attempt_id: Option<String>,
    pub r#gen: Option<i64>,
    pub state_wait: Option<TaskStateWait>,
    pub repair_open: Option<bool>,
    pub plan_question: bool,
}

/// Read one committed wait per Task, keyset ordered by Task id.
pub(crate) fn owner_inbox_task_waits(
    conn: &Connection,
    after: Option<&str>,
    task_id: Option<&str>,
    limit: usize,
) -> Result<Vec<TaskOwnerWaitRow>> {
    if !(1..=MAX_PAGE_ENTRIES).contains(&limit) {
        return Err(Error::invalid_field("limit", "Task inbox page size"));
    }
    let filter = if task_id.is_some() {
        "t.id=?2"
    } else {
        "t.id>COALESCE(?1,'')"
    };
    let sql = format!(
        "SELECT t.id,t.project_id,t.rev,t.status,
          CASE WHEN t.status='ready' AND json_extract(receipt.receipt,'$.task.rev')=t.rev
            AND json_extract(receipt.receipt,'$.task.status')='ready' THEN receipt.receipt END,
          attempt.attempt_id,attempt.gen,t.updated_at,
          CASE WHEN manager.value IS NOT NULL THEN json_extract(manager.value,'$.reason')
            WHEN t.status='held' AND t.held_reason='provider' AND t.provider_wait_scope='cyber_policy'
              THEN COALESCE(json_extract(t.counters,'$.wait.value.reason'),'cyber_policy_route')
            WHEN t.status='held' THEN COALESCE(t.held_reason,'provider')
            WHEN pending.seq IS NOT NULL THEN 'done_pending'
            WHEN t.status IN ('queued','review','integrating','checking')
              THEN COALESCE(json_extract(t.counters,'$.wait.value.reason'),t.status) END,
          CASE WHEN pending.seq IS NULL THEN COALESCE(manager.value,json_extract(t.counters,'$.wait.value')) END,
          COALESCE(pending.ts,CASE WHEN manager.value IS NOT NULL THEN json_extract(t.counters,'$.manager_wait.since') END,
                   json_extract(t.counters,'$.wait.since'),t.updated_at),
          manager.value IS NOT NULL,
          repair.status NOT IN ('done','cancelled'),json_extract(t.counters,'$.repair.since'),
          EXISTS(SELECT 1 FROM tasks child WHERE child.id=t.id AND {} IS NOT NULL)
        FROM tasks t
        LEFT JOIN tasks repair ON repair.id=json_extract(t.counters,'$.repair.id')
          AND t.rev=json_extract(t.counters,'$.repair.rev')
        LEFT JOIN json_each(t.counters,'$.manager_wait') manager ON manager.key='value'
          AND t.status='held' AND t.held_reason='children' AND t.plan_ready=0
          AND (json_extract(manager.value,'$.reason')<>'gate:manager_claim' OR {TASK_MANAGER_CLAIM_OWNER})
        LEFT JOIN task_admissions receipt ON t.status='ready' AND receipt.id=(
          SELECT a2.id FROM task_admissions a2 WHERE a2.task_id=t.id AND a2.method='task.claim'
          ORDER BY a2.created_at DESC,a2.id DESC LIMIT 1)
        LEFT JOIN task_attempts attempt ON attempt.task_id=t.id AND attempt.gen=t.gen
          AND attempt.attempt_id=t.current_attempt_id
        LEFT JOIN events pending ON pending.seq=CASE WHEN t.status='running' THEN (
          SELECT e.seq {} AND t.id=attempt.task_id ORDER BY e.seq DESC LIMIT 1
        ) END
        WHERE {filter}
          AND (t.status='held'
               OR pending.seq IS NOT NULL
               OR t.status='queued'
               OR (t.status IN ('review','integrating','checking') AND json_extract(t.counters,'$.wait') IS NOT NULL) OR
               (t.status='ready' AND json_extract(receipt.receipt,'$.task.rev')=t.rev
                AND json_extract(receipt.receipt,'$.task.status')='ready'
                AND json_extract(receipt.receipt,'$.claim_blocker.reason') IS NOT NULL))
        ORDER BY t.id LIMIT ?3",
        tasks::PLAN_QUESTION, crate::tasks::PENDING_TASK_DONE,
    );
    let mut statement = conn.prepare_cached(&sql).map_err(sql_error!())?;
    let rows = statement
        .query_map(params![after, task_id, limit as i64], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                read_task_enum::<TaskStatus>(row, 3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<i64>>(6)?,
                row.get::<_, i64>(7)?,
                row.get::<_, Option<String>>(8)?
                    .map(|reason| {
                        Ok::<_, rusqlite::Error>(TaskStateWait {
                            reason,
                            saved: row.get(9)?,
                            manager: row.get(11)?,
                            since_ms: row.get(10)?,
                        })
                    })
                    .transpose()?,
                row.get::<_, Option<bool>>(12)?,
                row.get::<_, Option<i64>>(13)?,
                row.get::<_, bool>(14)?,
            ))
        })
        .map_err(sql_error!())?;
    let rows = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    rows.into_iter()
        .map(
            |(
                task_id,
                project_id,
                rev,
                status,
                receipt,
                attempt_id,
                generation,
                changed_at_ms,
                state_wait,
                repair,
                repair_since,
                plan_question,
            )| {
                let outcome = receipt
                    .as_deref()
                    .map(serde_json::from_str::<TaskClaimOutcome>)
                    .transpose()
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "stored Task claim receipt is invalid",
                        )
                    })?;
                let blocker = outcome
                    .as_ref()
                    .and_then(|value| value.claim_blocker.clone());
                let transition = outcome
                    .as_ref()
                    .and_then(|value| value.blocker_transition.clone());
                let changed_at_ms = transition
                    .as_ref()
                    .map_or(changed_at_ms, |v| v.changed_at_ms);
                let since = state_wait
                    .as_ref()
                    .map_or(changed_at_ms, |wait| wait.since_ms);
                let claim_reason = blocker.as_ref().map(|value| value.reason);
                Ok(TaskOwnerWaitRow {
                    plan_question,
                    // A temporary blocker can interrupt a ready Task's route wait
                    // without ending the open repair for this revision.
                    repair_open: repair.filter(|open| {
                        repair_since == Some(since)
                            || *open && claim_reason == Some(ClaimBlockerReason::Definition)
                    }),
                    task_id,
                    project_id,
                    rev,
                    status,
                    claim_reason,
                    blocking_ids: blocker
                        .as_ref()
                        .map_or_else(Vec::new, |value| value.blocking_ids.clone()),
                    retry_at_ms: blocker.as_ref().and_then(|value| value.retry_at_ms),
                    detail: blocker.and_then(|value| value.detail),
                    transition_key: transition
                        .as_ref()
                        .map(|value| value.transition_key.clone()),
                    changed_at_ms: since,
                    next_step: transition
                        .as_ref()
                        .map_or_else(String::new, |value| value.next_step.clone()),
                    owner_action: transition.and_then(|value| value.owner_action),
                    attempt_id,
                    r#gen: generation,
                    state_wait,
                })
            },
        )
        .collect()
}

impl Store {
    pub fn task_current_stop(&self, task: &str) -> Result<Option<core::api::TaskStopView>> {
        self.ensure_committed_reads()?;
        let choice: Option<(String, core::api::TaskStopStatus, Option<String>, Option<i64>)> =
            self.connection.query_row(
                "SELECT h.scope_json,h.state,h.reason,
                        json_extract(a.stop_proof_json,'$.observed_at_ms')
                 FROM tasks t JOIN task_assignment_history h ON h.task_id=t.id AND h.kind='stop'
                 LEFT JOIN task_attempts a ON a.task_id=h.task_id AND a.gen=h.gen AND a.attempt_id=h.attempt_id
                 WHERE t.id=?1 AND (
                   h.attempt_id=t.current_attempt_id
                   OR (t.current_attempt_id IS NULL AND h.gen=t.gen))
                 ORDER BY h.created_at DESC,h.op_id DESC LIMIT 1",
                [task],
                |row| Ok((row.get(0)?, read_task_enum(row, 1)?, row.get(2)?, row.get(3)?)),
            ).optional().map_err(sql_error!())?;
        choice
            .map(|(scope, status, reason, proof_at_ms)| {
                let scope = serde_json::from_str(&scope).map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Stored Task Stop scope is invalid",
                    )
                })?;
                Ok(core::api::TaskStopView {
                    scope,
                    status,
                    reason,
                    proof_at_ms,
                })
            })
            .transpose()
    }

    /// Return the current normalized Attempt and only the blocker receipt that
    /// still applies to this exact ready Task revision.
    pub fn task_execution_projection(
        &self,
        task_id: &str,
    ) -> Result<(Option<TaskAttempt>, Option<ClaimBlocker>)> {
        self.ensure_committed_reads()?;
        let (status, rev, current_attempt): (TaskStatus, i64, Option<String>) = self
            .connection
            .query_row(
                "SELECT status,rev,current_attempt_id FROM tasks WHERE id=?1",
                [task_id],
                |row| Ok((read_task_enum(row, 0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task not found"))?;
        let attempt = current_attempt
            .map(|id| load_task_attempt_on(&self.connection, task_id, id))
            .transpose()?
            .flatten();
        let blocker =
            if status == TaskStatus::Ready {
                let receipt: Option<String> = self.connection.query_row(
                "SELECT receipt FROM task_admissions WHERE task_id=?1 AND method='task.claim'
                 ORDER BY created_at DESC,id DESC LIMIT 1", [task_id], |row| row.get(0)
            ).optional().map_err(sql_error!())?;
                receipt
                    .as_deref()
                    .map(serde_json::from_str::<TaskClaimOutcome>)
                    .transpose()
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "stored Task claim receipt is invalid",
                        )
                    })?
                    .filter(|outcome| {
                        outcome.task.rev == rev && outcome.task.status == TaskStatus::Ready
                    })
                    .and_then(|outcome| outcome.claim_blocker)
            } else {
                None
            };
        Ok((attempt, blocker))
    }
}

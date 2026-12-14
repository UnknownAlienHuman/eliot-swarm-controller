use super::*;

pub(crate) fn task_workspace_owner_wait(retry_at_ms: Option<i64>) -> core::api::OwnerWait {
    core::api::OwnerWait {
        reason: "task_workspace_base_unavailable".into(),
        next_step: "Swarm will recheck the registered checkout and local Workspace base.".into(),
        next_at_ms: retry_at_ms,
        owner_action: Some(
            "Restore the registered checkout or its exact local base commit.".into(),
        ),
    }
}

pub(crate) struct TaskStateWait {
    pub reason: String,
    pub delivery_id: Option<String>,
    pub since_ms: i64,
    pub hold_due_ms: Option<i64>,
    pub hold_probe_active: bool,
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
    pub intent_id: Option<String>,
    pub intent_kind: Option<TaskIntentKind>,
    pub dispatch_state: Option<TaskDispatchState>,
    pub state_wait: Option<TaskStateWait>,
    pub cloud_orphan_delivery_id: Option<String>,
    pub cloud_orphan_admitted_at_ms: Option<i64>,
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
    let sql = format!("SELECT t.id,t.project_id,t.rev,t.status,
          CASE WHEN t.status='ready' AND json_extract(receipt.receipt,'$.task.rev')=t.rev
            AND json_extract(receipt.receipt,'$.task.status')='ready' THEN receipt.receipt END,
          a.attempt_id,a.gen,i.op_id,i.kind,i.state,
          COALESCE(i.updated_at,t.updated_at),i.reason,
          CASE WHEN json_extract(manager.text,'$.reason')='gate:manager_claim' THEN 'gate:manager_claim'
            WHEN t.status='held' AND t.held_reason='provider' AND t.provider_wait_scope='cyber_policy'
              THEN COALESCE(json_extract(m.text,'$.reason'),'cyber_policy_route')
            WHEN t.status='held' THEN COALESCE(t.held_reason,'provider')
            WHEN t.status='running' AND h.task_probe_op IS NOT NULL THEN 'provider'
            WHEN t.status='queued'
              OR (t.status IN ('review','integrating','checking') AND m.delivery_id IS NOT NULL)
              THEN t.status END,
          COALESCE(manager.delivery_id,m.delivery_id),
          COALESCE(manager.admitted_at,m.admitted_at,t.updated_at),
          COALESCE(h.next_probe_at,h.retry_after),h.task_probe_op IS NOT NULL,
          cloud_orphan.delivery_id,cloud_orphan.admitted_at
        FROM tasks t
        LEFT JOIN messages m ON m.thread='task:' || t.id
          AND m.recipient=0 AND m.owner_wait_closed_at IS NULL
        LEFT JOIN messages manager ON manager.thread='task-manager:' || t.id
          AND manager.recipient=0 AND manager.owner_wait_closed_at IS NULL
          AND t.status='held' AND t.held_reason='children'
          AND (json_extract(t.counters,'$.aux_restarts')>=3
            OR (t.plan_ready=0 AND json_extract(manager.text,'$.reason')='gate:manager_claim'
                AND {TASK_MANAGER_CLAIM_OWNER}))
        LEFT JOIN provider_holds h ON h.scope=t.provider_wait_scope
        LEFT JOIN task_admissions receipt ON t.status='ready' AND receipt.id=(
          SELECT a2.id FROM task_admissions a2 WHERE a2.task_id=t.id AND a2.method='task.claim'
          ORDER BY a2.created_at DESC,a2.id DESC LIMIT 1)
        LEFT JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
        LEFT JOIN messages cloud_orphan ON cloud_orphan.recipient=0
          AND cloud_orphan.thread='task-cloud:' || t.id
          AND cloud_orphan.owner_wait_closed_at IS NULL
          AND CASE WHEN json_valid(cloud_orphan.text)
              THEN json_extract(cloud_orphan.text,'$.reason') END='cloud_orphaned'
          AND EXISTS (
            SELECT 1 FROM task_remote_runtimes rr
            WHERE rr.swarm_task_id=t.id AND rr.gen=t.gen AND rr.attempt_id=a.attempt_id
              AND rr.orphan=1 AND rr.terminal_id IS NULL
          )
        LEFT JOIN task_runtime_intents i ON i.op_id=(
          SELECT ri.op_id FROM task_runtime_intents ri
          WHERE ri.task_id=t.id AND ri.gen=t.gen AND ri.attempt_id=a.attempt_id AND (
            (ri.state='unknown' AND NOT (
              ri.kind='stop' AND a.status='stopped'
              AND EXISTS (
                SELECT 1 FROM task_remote_runtimes rr
                WHERE rr.swarm_task_id=ri.task_id AND rr.gen=ri.gen
                  AND rr.attempt_id=ri.attempt_id
                  AND rr.task_id IS NOT NULL AND rr.session_id IS NOT NULL
                  AND rr.terminal_id IS NOT NULL
                  AND rr.state_class IN ('terminal_ok','terminal_fail','terminal_cancel')
              )
            ))
            OR (CASE WHEN json_valid(ri.reason)
                    THEN json_extract(ri.reason,'$.wait.retry_at_ms') END > ri.updated_at
                AND (ri.state IN ('planned','sending')
                     OR (ri.kind='revision_changed' AND ri.state='applied' AND ri.rev=t.rev)
                     OR (ri.kind='start' AND ri.state='applied' AND (a.status='starting'
                         OR CASE WHEN json_valid(ri.reason)
                         THEN json_extract(ri.reason,'$.wait.recover_start') END = 1))
                     ))
          )
          ORDER BY ri.updated_at DESC,ri.op_id LIMIT 1)
        WHERE {filter}
          AND (i.op_id IS NOT NULL OR cloud_orphan.delivery_id IS NOT NULL OR t.status='held'
               OR (t.status='running' AND h.task_probe_op IS NOT NULL)
               OR t.status='queued'
               OR (t.status IN ('review','integrating','checking') AND m.delivery_id IS NOT NULL) OR
               (t.status='ready' AND json_extract(receipt.receipt,'$.task.rev')=t.rev
                AND json_extract(receipt.receipt,'$.task.status')='ready'
                AND json_extract(receipt.receipt,'$.claim_blocker.reason') IS NOT NULL))
        ORDER BY t.id LIMIT ?3");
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
                row.get::<_, Option<String>>(7)?,
                row.get::<_, Option<String>>(8)?,
                row.get::<_, Option<String>>(9)?,
                row.get::<_, i64>(10)?,
                row.get::<_, Option<String>>(11)?,
                row.get::<_, Option<String>>(12)?
                    .map(|reason| {
                        Ok::<_, rusqlite::Error>(TaskStateWait {
                            reason,
                            delivery_id: row.get(13)?,
                            since_ms: row.get(14)?,
                            hold_due_ms: row.get(15)?,
                            hold_probe_active: row.get(16)?,
                        })
                    })
                    .transpose()?,
                row.get::<_, Option<String>>(17)?,
                row.get::<_, Option<i64>>(18)?,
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
                intent_id,
                intent_kind,
                dispatch_state,
                changed_at_ms,
                intent_reason,
                state_wait,
                cloud_orphan_delivery_id,
                cloud_orphan_admitted_at_ms,
            )| {
                let outcome = receipt
                    .as_deref()
                    .map(decode_legacy_task_claim_outcome)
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
                let wait = TaskIntentReason::read(intent_reason)?.wait;
                let unresolved_custody = dispatch_state.as_deref() == Some("unknown");
                let waiting_on_runtime = intent_id.is_some();
                Ok(TaskOwnerWaitRow {
                    task_id,
                    project_id,
                    rev,
                    status,
                    claim_reason: blocker.as_ref().map(|value| value.reason),
                    blocking_ids: blocker
                        .as_ref()
                        .map_or_else(Vec::new, |value| value.blocking_ids.clone()),
                    retry_at_ms: wait.as_ref().map(|wait| wait.retry_at_ms)
                        .or_else(|| blocker.as_ref().and_then(|value| value.retry_at_ms)),
                    detail: wait.map(|wait| wait.detail)
                        .or_else(|| blocker.as_ref().and_then(|value| value.detail.clone())),
                    transition_key: transition
                        .as_ref()
                        .map(|value| value.transition_key.clone())
                        .or(intent_id.clone()),
                    changed_at_ms: transition
                        .as_ref()
                        .map_or(changed_at_ms, |value| value.changed_at_ms),
                    next_step: if unresolved_custody {
                        "Swarm will recheck the original Runtime and exact turn, including retained native history when available. The Workspace and account slot stay reserved until custody closes."
                            .to_owned()
                    } else if waiting_on_runtime {
                        "Swarm will recheck the blocked operation after its retry delay.".to_owned()
                    } else {
                        transition
                            .as_ref()
                            .map_or_else(String::new, |value| value.next_step.clone())
                    },
                    owner_action: if waiting_on_runtime {
                        None
                    } else {
                        transition.and_then(|value| value.owner_action)
                    },
                    attempt_id,
                    r#gen: generation,
                    intent_id,
                    intent_kind: intent_kind
                        .as_deref()
                        .map(read_task_enum_value)
                        .transpose()
                        .map_err(sql_error!())?,
                    dispatch_state: dispatch_state
                        .as_deref()
                        .map(read_task_enum_value)
                        .transpose()
                        .map_err(sql_error!())?,
                    state_wait,
                    cloud_orphan_delivery_id,
                    cloud_orphan_admitted_at_ms,
                })
            },
        )
        .collect()
}

/// Upgrade the active wait or the one covered by an Owner pause before dispatch.
/// A later pause rewrites both Task and Attempt timestamps, but not Start receipts.
pub(crate) fn recover_legacy_waits_tx(
    tx: &Transaction<'_>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let waits = {
        let mut statement = db!(tx.prepare(
            "SELECT t.id,a.route_binding_json,COALESCE((
                     SELECT MAX(i.updated_at) FROM task_runtime_intents i
                     WHERE i.attempt_id=a.attempt_id AND i.task_id=t.id AND i.gen=t.gen
                       AND i.rev=t.rev AND i.kind='start' AND i.state='refused'
                 ),a.updated_at)
             FROM tasks t LEFT JOIN task_attempts a
               ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
               AND a.gen=t.gen AND a.authorized_rev=t.rev AND a.role='executor'
               AND ((a.status='lost' AND a.native_work='confirmed_absent')
                 OR (a.status='parked' AND a.native_work='observed'))
             WHERE t.status='held' AND (CASE WHEN t.held_reason='blocked:owner_stop'
               THEN t.held_reason_before ELSE t.held_reason END)='auth_required'"
        ));
        let rows = db!(statement.query_map([], |row| Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<i64>>(2)?,
        ))));
        db!(rows.collect::<rusqlite::Result<Vec<_>>>())
    };
    for (task, raw, refused_at) in waits {
        let (reason, scope) = if let Some((route, refused_at)) = raw
            .as_deref()
            .and_then(|s| serde_json::from_str::<AcceptedRouteBinding>(s).ok())
            .zip(refused_at)
        {
            let scope =
                crate::auth_login::recover_task_auth_scope_tx(tx, &route, refused_at, now, events)?;
            ("provider", scope)
        } else {
            // No exact route to probe. Keep recovery visible and custody-fenced.
            (core::TaskBlocker::Access.reason(), None)
        };
        tasks::replace_legacy_wait_tx(tx, &task, reason, scope.as_deref(), now)?;
    }
    Ok(())
}

impl Store {
    pub fn task_current_stop(&self, task: &str) -> Result<Option<core::api::TaskStopView>> {
        self.ensure_committed_reads()?;
        let choice: Option<(String, core::api::TaskStopStatus, Option<String>, Option<i64>)> =
            self.connection.query_row(
                "SELECT i.scope_json,i.state,i.reason,
                        CASE WHEN i.state IN ('confirmed_absent','applied')
                             THEN json_extract(c.stop_proof_json,'$.observed_at_ms') END
                 FROM tasks t JOIN task_runtime_intents i ON i.task_id=t.id AND i.kind='stop'
                 LEFT JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
                 WHERE t.id=?1 AND (
                   i.attempt_id=t.current_attempt_id
                   OR (t.current_attempt_id IS NULL AND i.gen=t.gen))
                 ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1",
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
                    reason: TaskIntentReason::read(reason)?.reason,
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
                    .map(decode_legacy_task_claim_outcome)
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

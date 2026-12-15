use super::*;

const TASK_SUMMARY_COLUMNS: &str = "
    t.id,t.rev,t.gen,t.status,t.held_reason,t.kind,t.mode,t.review,
    t.creation_workflow_rev,t.plan_ready,
    (SELECT p.rev FROM export_pending p WHERE p.task_id=t.id AND p.exported_oid IS NOT NULL
       ORDER BY p.rev DESC LIMIT 1),
    (SELECT p.blocked_reason FROM export_pending p WHERE p.task_id=t.id AND p.blocked_reason IS NOT NULL
       ORDER BY p.rev LIMIT 1),
    t.project_id";

pub(crate) const PENDING_TASK_DONE: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    JOIN events e ON json_extract(e.data,'$.task_id')=t.id AND e.seq>t.done_seq
    WHERE e.kind='task.done_submitted' AND e.source='daemon'
      AND a.role='executor' AND a.authorized_rev=t.rev
      AND json_extract(e.data,'$.scope.rev')=t.rev
      AND json_extract(e.data,'$.scope.gen')=t.gen
      AND json_extract(e.data,'$.scope.attempt_id')=t.current_attempt_id";

pub(crate) const TASK_DONE_DISPATCHABLE: &str = "AND t.status='running' AND a.status='running'";

// Older stores can retain multiple submissions above done_seq. A deferred
// newest submission fences its predecessors, never a newer submission.
pub(crate) const TASK_DONE_DUE: &str = "CASE WHEN json_extract(t.counters,'$.done_wait.seq')>=e.seq
    THEN json_extract(t.counters,'$.done_wait.due') ELSE e.ts END";

impl Store {
    pub fn task_result(&self, task: &str) -> Result<Option<TaskResult>> {
        self.ensure_committed_reads()?;
        task_result_on(&self.connection, task)
    }

    pub fn list_tasks(
        &self,
        request: &TaskListRequest,
        secrets: &core::SecretPolicy,
    ) -> Result<TaskListResponse> {
        self.list_tasks_scoped(request, secrets, None)
    }

    pub fn list_tasks_scoped(
        &self,
        request: &TaskListRequest,
        secrets: &core::SecretPolicy,
        allowed_projects: Option<&[String]>,
    ) -> Result<TaskListResponse> {
        request.validate()?;
        self.ensure_committed_reads()?;
        if let (Some(project), Some(allowed)) = (&request.project_id, allowed_projects)
            && !allowed.iter().any(|candidate| candidate == project)
        {
            return Ok(TaskListResponse {
                tasks: Vec::new(),
                next_after: None,
            });
        }
        if allowed_projects.is_some_and(|allowed| allowed.is_empty()) {
            return Ok(TaskListResponse {
                tasks: Vec::new(),
                next_after: None,
            });
        }
        let (sql, scope) = if let Some(allowed) = allowed_projects {
            let selected = request
                .project_id
                .as_ref()
                .map_or(allowed, std::slice::from_ref);
            (
                format!(
                    "SELECT {TASK_SUMMARY_COLUMNS},json_extract(p.definition,'$.goal')
                     FROM tasks t LEFT JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev
                     WHERE t.id>?1 AND t.project_id IN (
                         SELECT r.id FROM project_registrations r JOIN json_each(?3) g ON r.id=g.value
                     ) ORDER BY t.id LIMIT ?2"
                ),
                Some(encode_json(&selected)?),
            )
        } else if let Some(project) = &request.project_id {
            (
                format!(
                    "SELECT {TASK_SUMMARY_COLUMNS},json_extract(p.definition,'$.goal')
                     FROM tasks t LEFT JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev
                     WHERE t.id>?1 AND t.project_id=?3 ORDER BY t.id LIMIT ?2"
                ),
                Some(project.clone()),
            )
        } else {
            (
                format!(
                    "SELECT {TASK_SUMMARY_COLUMNS},NULL FROM tasks t
                     WHERE t.id>?1 AND ?3 IS NULL ORDER BY t.id LIMIT ?2"
                ),
                None,
            )
        };
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let mut rows = db!(statement.query(params![
            request.after.as_deref().unwrap_or_default(),
            request.limit as i64 + 1,
            scope,
        ]));
        let mut tasks = Vec::with_capacity(request.limit);
        while let Some(row) = db!(rows.next()) {
            if tasks.len() == request.limit {
                let next_after = tasks.last().map(|task: &TaskSummary| task.task_id.clone());
                return Ok(TaskListResponse { tasks, next_after });
            }
            let mut task = db!(read_summary(row));
            if let Some(goal) = db!(row.get::<_, Option<String>>(13)) {
                task.set_title(&goal, secrets);
            }
            tasks.push(task);
        }
        Ok(TaskListResponse {
            tasks,
            next_after: None,
        })
    }

    pub fn task_definition(&self, task_id: &str) -> Result<(TaskSummary, TaskDefinition)> {
        self.ensure_committed_reads()?;
        task_definition_on(&self.connection, task_id)
    }
}

pub(crate) fn require_registered_task_project(conn: &Connection, project_id: &str) -> Result<()> {
    require_nonempty(project_id, "Task Project ID")?;
    let registered: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM project_registrations WHERE id=?1)",
        [project_id],
        |row| row.get(0),
    ));
    if !registered {
        return Err(Error::new(
            ErrorCode::NotFound,
            "Task Project ID is not registered",
        ));
    }
    Ok(())
}

impl Store {
    /// Snapshot pending work without treating held waits or unresolved external
    /// effects as controller stalls.
    pub fn pending_controller_work(&self, now: i64) -> Result<Vec<crate::PendingControllerWork>> {
        self.ensure_committed_reads()?;
        let task_done = format!(
            "SELECT 'task_result' AS controller, 'task.done' AS code,
                    json_extract(e.data,'$.scope.op_id') AS item,
                    'Task ' || t.id || ' awaits result dispatch. ' ||
                      COALESCE(json_extract(t.counters,'$.done_wait.detail'),'No observation recorded.') AS message,
                    e.ts AS since_ms
               {pending_done} {dispatchable}",
            pending_done = PENDING_TASK_DONE,
            dispatchable = TASK_DONE_DISPATCHABLE,
        );
        let mut statement = self
            .connection
            .prepare(
                &format!(
                    "SELECT controller, code, item, message, since_ms FROM (
                     SELECT CASE WHEN verb LIKE 'task.%' THEN 'task_controller'
                                 WHEN verb LIKE 'mail.%' THEN 'mail'
                                 WHEN verb LIKE '%launch%' THEN 'launch'
                                 WHEN verb LIKE '%provider%' OR verb LIKE '%switch%' THEN 'provider_switch'
                                 ELSE 'command_dispatch' END AS controller,
                       verb AS code, id AS item,
                       verb || ' command ' || id || ' awaits dispatch' AS message,
                       updated_at AS since_ms
                     FROM commands WHERE state='accepted' OR (state='queued' AND NOT EXISTS (
                       SELECT 1 FROM agents a WHERE a.id=commands.target AND a.state IN ('busy','waiting')))
                     UNION ALL {task_done}
                     UNION ALL
                     SELECT 'task_controller','task.claim',t.id,'Ready Task has no claim decision',t.updated_at
                     FROM tasks t WHERE t.status='ready' AND t.mode='direct' AND t.gate_wait IS NULL
                       AND NOT EXISTS (SELECT 1 FROM task_admissions a WHERE a.task_id=t.id
                           AND a.method='task.claim' AND json_extract(a.receipt,'$.task.rev')=t.rev
                           AND json_array_length(a.receipt,'$.claim_blockers')>0)
                     UNION ALL
                     SELECT 'provider_switch','provider.probe',scope,'Provider retry probe is overdue',
                            MAX(updated_at,COALESCE(retry_after,next_probe_at))
                     FROM provider_holds WHERE state='held' AND COALESCE(retry_after,next_probe_at)<=?1
                       AND probe_profile IS NOT NULL AND probe_outcome_unknown=0
                     UNION ALL
                     SELECT 'runtime', 'runtime.intent.' || kind, op_id,
                       kind || ' intent for task ' || task_id || ' awaits completion', updated_at
                     FROM task_runtime_intents WHERE state IN ('planned','sending') AND kind<>'revision_changed'
                     UNION ALL
                     SELECT 'integration', 'integration.' || s.kind, s.id,
                       s.kind || ' for task ' || s.task_id || ' awaits completion', s.updated_at
                     FROM integration_steps s JOIN tasks t ON t.id=s.task_id
                     WHERE s.state IN ('planned','sending')
                       AND s.outcome IS NOT 'gate_wait' AND t.gate_wait IS NULL
                       AND NOT EXISTS (SELECT 1 FROM check_runs r WHERE r.task_id=s.task_id AND r.status='running')
                     UNION ALL
                     SELECT 'launch', 'launch.enqueue', q.id,
                       'queued launch ' || q.id || ' awaits launch controller', w.created_at
                     FROM launch_intents q JOIN writes w ON w.id=q.id
                     WHERE w.method IN ('launch.enqueue','command.submit.launch')
                       AND json_extract(w.result,'$.state')='queued' AND json_extract(w.result,'$.reason') IS NULL
                     UNION ALL
                     SELECT 'agent_wake','wake.delivery',id,'Wake awaits delivery to Agent ' || agent,
                         MAX(created_at,delivery_next_at) FROM agent_wakes
                       WHERE state IN ('satisfied','delivery_pending') AND delivery_next_at<=?1
                     UNION ALL
                     SELECT 'task_exports','export.pending',p.task_id || '/' || p.rev,
                       'Task definition export is pending',t.updated_at
                     FROM export_pending p JOIN tasks t ON t.id=p.task_id
                     WHERE p.exported_oid IS NULL AND p.blocked_reason IS NULL
                     UNION ALL
                     SELECT 'trigger_scheduler','trigger.pending',c.pending_id,
                       'Trigger ' || c.trigger_id || ' awaits admission',e.ts
                     FROM trigger_checkpoints c JOIN events e ON e.seq=c.pending_event_seq
                     WHERE c.enabled=1 AND c.retired=0 AND c.pending_id IS NOT NULL
                     UNION ALL
                     SELECT 'task_publication','branch.pending',id,'Task ' || id || ' awaits origin branch readback',
                       json_extract(counters,'$.branch_checkpoint.since') FROM tasks
                       WHERE status IN ('running','checking','queued','review') AND json_extract(counters,'$.branch_checkpoint.confirmed')=0
                     UNION ALL
                     SELECT 'checks','check.unsettled',r.id,'Check ' || r.check_id || ' has no active worker receipt',r.started_at
                     FROM check_runs r WHERE r.status='running' AND r.check_id<>'secret_scan' AND r.ci_receipt IS NULL
                       AND (json_extract(r.local_receipt,'$.process') IS NULL OR json_extract(r.local_receipt,'$.completed') IS NOT NULL)
                     UNION ALL
                     SELECT 'checks','check.queued',r.id,'Task ' || t.id || ' awaits check ' || r.check_id,t.updated_at
                     FROM check_runs r JOIN tasks t ON t.id=r.task_id
                     WHERE r.status='queued' AND t.status IN ('checking','integrating') AND r.rev=t.rev AND r.gen=t.gen
                       AND NOT EXISTS (SELECT 1 FROM check_runs busy WHERE busy.task_id=t.id AND busy.status='running')
                     UNION ALL
                     SELECT 'mail', 'mail.delivery', CAST(m.id AS TEXT),
                       'mail delivery to Agent ' || m.recipient || ' awaits presentation', m.admitted_at
                     FROM messages m JOIN agents a ON a.id=m.recipient WHERE a.state='idle' AND a.archived=0
                       AND a.observe_only=0 AND m.inline_wake_retries<2 AND m.presented_at IS NULL AND m.read_at IS NULL
                       AND m.presentation_command IS NULL AND m.wake=1
                 ) WHERE since_ms <= ?1 - 180000 ORDER BY controller, since_ms, item"
                ),
            )
            .map_err(sql_error!())?;
        let mut rows = statement.query([now]).map_err(sql_error!())?;
        let mut result: Vec<crate::PendingControllerWork> = Vec::new();
        while let Some(row) = rows.next().map_err(sql_error!())? {
            let entry = crate::PendingControllerWork {
                controller: row.get(0).map_err(sql_error!())?,
                code: row.get(1).map_err(sql_error!())?,
                item: row.get(2).map_err(sql_error!())?,
                message: row.get(3).map_err(sql_error!())?,
                since_ms: row.get(4).map_err(sql_error!())?,
            };
            if result
                .last()
                .is_none_or(|previous| previous.controller != entry.controller)
            {
                result.push(entry);
            }
        }
        Ok(result)
    }
}

/// Read just the current revision's selector inside claim and gate checks.
pub(crate) fn task_class_on(conn: &Connection, task: &str) -> Result<core::api::TaskClass> {
    let class: Option<String> = db!(conn.query_row(
        "SELECT json_extract(p.definition,'$.class') FROM tasks t
         JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev WHERE t.id=?1",
        [task],
        |row| row.get(0),
    ));
    class
        .map(|name| {
            name.parse()
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Stored Task class is invalid"))
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(crate) fn task_definition_on(
    db: &Connection,
    task_id: &str,
) -> Result<(TaskSummary, TaskDefinition)> {
    let sql = format!(
        "SELECT {TASK_SUMMARY_COLUMNS},p.definition FROM tasks t
        JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev WHERE t.id=?1"
    );
    let (summary, definition): (_, String) = db
        .query_row(&sql, [task_id], |row| {
            Ok((read_summary(row)?, row.get(13)?))
        })
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task not found"))?;
    Ok((summary, decode(&definition)?))
}

pub(crate) fn accepted_task_workflow(conn: &Connection) -> Result<(i64, WorkflowDefinition)> {
    let (rev, workflow) = crate::definitions::workflow_head(conn)?;
    workflow.map(|workflow| (rev, workflow)).ok_or_else(|| {
        Error::new(
            ErrorCode::BadState,
            "no accepted workflow; Owner can use workflow.edit",
        )
    })
}

pub(crate) fn task_result_on(conn: &Connection, task: &str) -> Result<Option<TaskResult>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT result FROM tasks WHERE id=?1 AND json_extract(result,'$.scope.rev')=rev
           AND json_extract(result,'$.scope.gen')=gen",
            [task],
            |row| row.get(0),
        )
        .optional());
    raw.as_deref().map(decode).transpose()
}

pub(crate) fn task_summary(conn: &Connection, id: &str) -> Result<TaskSummary> {
    let sql = format!("SELECT {TASK_SUMMARY_COLUMNS} FROM tasks t WHERE t.id=?1");
    conn.query_row(&sql, [id], read_summary)
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task not found"))
}

fn read_summary(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskSummary> {
    Ok(TaskSummary {
        task_id: row.get(0)?,
        rev: row.get(1)?,
        r#gen: row.get(2)?,
        status: read_enum(row, 3)?,
        held_reason: row.get(4)?,
        kind: read_enum(row, 5)?,
        mode: read_enum(row, 6)?,
        review: row.get(7)?,
        creation_workflow_rev: row.get(8)?,
        plan_ready: row.get(9)?,
        exported_rev: row.get(10)?,
        export_blocked_reason: row.get(11)?,
        project_id: row.get(12)?,
        title: None,
    })
}

fn read_enum<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> rusqlite::Result<T> {
    let name: String = row.get(column)?;
    serde_json::from_value(Value::String(name)).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Text,
            Box::new(err),
        )
    })
}

pub(crate) fn enum_text(value: impl serde::Serialize) -> Result<String> {
    match serde_json::to_value(value) {
        Ok(Value::String(name)) => Ok(name),
        _ => Err(Error::new(ErrorCode::Internal, "Task enum encoding failed")),
    }
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Stored Task data is invalid"))
}

pub(crate) fn check_dependencies(tx: &Transaction<'_>, id: &str, depends: &[String]) -> Result<()> {
    if depends.is_empty() {
        return Ok(());
    }
    let depends = encode_json(&depends)?;
    let cycle: bool = db!(tx.query_row(
        "WITH RECURSIVE reachable(id) AS (
             SELECT value FROM json_each(?1)
             UNION SELECT dep.value FROM reachable r JOIN tasks t ON t.id=r.id JOIN json_each(t.depends) dep
         ) SELECT EXISTS(SELECT 1 FROM reachable WHERE id=?2)",
        params![depends,id], |row| row.get(0),
    ));
    if cycle {
        return Err(Error::invalid_field(
            "definition.depends",
            "Task dependencies cannot form a cycle",
        ));
    }
    let missing: Option<String> = tx.query_row(
        "SELECT d.value FROM json_each(?1) d LEFT JOIN tasks t ON t.id=d.value WHERE t.id IS NULL LIMIT 1",
        [&depends], |row| row.get(0),
    ).optional().map_err(sql_error!())?;
    if let Some(missing) = missing {
        return Err(Error::new(
            ErrorCode::NotFound,
            format!("Dependency Task {missing} does not exist"),
        ));
    }
    Ok(())
}

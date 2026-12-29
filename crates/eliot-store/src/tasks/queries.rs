use super::*;

const TASK_SUMMARY_COLUMNS: &str = "
    t.id,t.rev,t.gen,t.status,t.held_reason,t.kind,t.mode,t.review,
    t.creation_workflow_rev,t.plan_ready,
    (SELECT p.rev FROM export_pending p WHERE p.task_id=t.id AND p.exported_oid IS NOT NULL
       ORDER BY p.rev DESC LIMIT 1),
    (SELECT p.blocked_reason FROM export_pending p WHERE p.task_id=t.id AND p.blocked_reason IS NOT NULL
       ORDER BY p.rev LIMIT 1),
    t.project_id";

pub(crate) const MISSING_REPORT_STOP: &str = "missing-report-stop-";

// Strip the outer TEXT affinity so events_task_done can seek the JSON string key.
pub(crate) const PENDING_TASK_DONE: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    JOIN events e ON json_extract(e.data,'$.task_id')=+t.id AND e.seq>t.done_seq
    WHERE e.kind='task.done_submitted' AND e.source='daemon'
      AND a.role='executor' AND a.authorized_rev=t.rev
      AND json_extract(e.data,'$.scope.rev')=t.rev
      AND json_extract(e.data,'$.scope.gen')=t.gen
      AND json_extract(e.data,'$.scope.attempt_id')=t.current_attempt_id";

pub(crate) const TASK_DONE_DISPATCHABLE: &str = "AND t.status='running' AND a.status='running'";

// Result selection and its custody deadline must agree on the prior writer.
pub(crate) const SUPERSEDED_CHECK_WRITER: &str = "FROM check_runs r WHERE r.status='superseded'
    AND r.id NOT GLOB 'secret-scan-retry-*'
    AND r.id NOT GLOB 'secret-scan-first-*'
    AND r.local_receipt IS NOT NULL AND (json_type(r.local_receipt,'$.completed')='null'
        OR json_extract(r.local_receipt,'$.cleanup_pending')=1)";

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

pub(crate) fn require_task_definition_project_on(
    conn: &Connection,
    definition: &TaskDefinition,
) -> Result<()> {
    if definition.kind != TaskKind::Change || task_control_replay_active(conn)? {
        return require_registered_task_project(conn, &definition.project_id);
    }
    require_nonempty(&definition.project_id, "Task Project ID")?;
    let project = crate::projects::load_project_registration(conn, &definition.project_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task Project ID is not registered"))?;
    project.require_task_publication_origin()?;
    Ok(())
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

pub(crate) fn check_dependencies(tx: &Connection, id: &str, depends: &[String]) -> Result<()> {
    if depends.is_empty() {
        return Ok(());
    }
    let depends = encode_json(&depends)?;
    let cycle: bool = db!(tx.query_row(
        "WITH RECURSIVE reachable(id) AS (
             SELECT value FROM json_each(?1)
             UNION SELECT dep.value FROM reachable r JOIN tasks t ON t.id=r.id JOIN json_each(t.depends) dep
             UNION SELECT json_extract(member.value,'$.task_id')
                   FROM reachable r JOIN tasks t ON t.id=r.id JOIN json_each(t.children) member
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

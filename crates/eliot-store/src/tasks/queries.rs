use super::*;

const TASK_SUMMARY_COLUMNS: &str = "
    t.id,t.rev,t.gen,t.status,t.held_reason,t.kind,t.mode,t.review,
    t.creation_workflow_rev,t.plan_ready,
    (SELECT p.rev FROM export_pending p WHERE p.task_id=t.id AND p.exported_oid IS NOT NULL
       ORDER BY p.rev DESC LIMIT 1),
    (SELECT p.exported_oid FROM export_pending p
       WHERE p.task_id=t.id AND p.exported_oid IS NOT NULL ORDER BY p.rev DESC LIMIT 1),
    t.project_id,t.journal_oid";

const MAX_TASK_STEPS: i64 = 50;
const MAX_TASK_STEP_BYTES: usize = 8 * 1024;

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
        let projects = match (allowed_projects, &request.project_id) {
            (_, Some(project)) => Some(encode_json(&[project])?),
            (Some(allowed), None) => Some(encode_json(&allowed)?),
            (None, None) => None,
        };
        // Titles need the current definition; an unscoped inventory omits them.
        let titled = projects.is_some() || request.since_ms.is_some();
        let sql = format!(
            "SELECT {TASK_SUMMARY_COLUMNS},
                    CASE WHEN {titled} THEN json_extract(p.definition,'$.goal') END
             FROM tasks t LEFT JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev
             WHERE (?1='' OR t.id<?1)
               AND (?3 IS NULL OR t.project_id IN (
                   SELECT r.id FROM project_registrations r JOIN json_each(?3) g ON r.id=g.value))
               AND (?4 IS NULL OR t.updated_at>=?4 OR t.status NOT IN ('done','cancelled'))
             ORDER BY t.id DESC LIMIT ?2"
        );
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let mut rows = db!(statement.query(params![
            request.after.as_deref().unwrap_or_default(),
            request.limit as i64 + 1,
            projects,
            request.since_ms,
        ]));
        let mut tasks = Vec::with_capacity(request.limit);
        while let Some(row) = db!(rows.next()) {
            if tasks.len() == request.limit {
                let next_after = tasks.last().map(|task: &TaskSummary| task.task_id.clone());
                return Ok(TaskListResponse { tasks, next_after });
            }
            let mut task = db!(read_summary(row));
            if let Some(goal) = db!(row.get::<_, Option<String>>(14)) {
                task.set_title(&goal, secrets);
            }
            if request.since_ms.is_some() {
                task.work = Some(task_work_on(&self.connection, &task.task_id, secrets)?);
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

    pub fn task_checks(
        &self,
        task: &str,
        secrets: &core::SecretPolicy,
    ) -> Result<Vec<core::api::TaskCheckView>> {
        self.ensure_committed_reads()?;
        let mut statement=db!(self.connection.prepare_cached(
            "SELECT id,check_id,coalesce(json_extract(ci_receipt,'$.subject.outgoing_oid'),subject_key),
                    status,exit_code,tests_passed,'task-check-output/'||job_id,coalesce(reason,findings),
                    json_extract(ci_receipt,'$.observation.state'),
                    coalesce(json_extract(ci_receipt,'$.observation.link'),
                       'https://'||json_extract(ci_receipt,'$.subject.github_repository')||'/commit/'||
                       json_extract(ci_receipt,'$.subject.outgoing_oid'))
             FROM check_runs WHERE task_id=?1 ORDER BY rowid DESC LIMIT ?2"
        ));
        let rows = db!(statement.query_map(params![task, MAX_TASK_STEPS], |row| Ok(
            core::api::TaskCheckView {
                id: row.get(0)?,
                check_id: row.get(1)?,
                subject_key: row.get(2)?,
                status: row.get(3)?,
                exit_code: row.get(4)?,
                tests_passed: row.get(5)?,
                output: row.get(6)?,
                detail: row
                    .get::<_, Option<String>>(7)?
                    .map(|s| secrets.redact_bounded(&s, 4096)),
                ci_state: row.get(8)?,
                ci_link: row.get(9)?,
            }
        )));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    /// What happened on a Task, the newest [`MAX_TASK_STEPS`], oldest first.
    pub fn task_steps(
        &self,
        task_id: &str,
        secrets: &core::SecretPolicy,
    ) -> Result<Vec<core::api::TaskStep>> {
        use eliot_core::api::TaskStepKind as Kind;
        self.ensure_committed_reads()?;
        let mut statement = db!(self.connection.prepare_cached(
            "SELECT e.ts,e.kind,json_extract(e.data,'$.verdict.request.verdict'),
                    COALESCE(json_extract(e.data,'$.request.text'),
                             json_extract(e.data,'$.verdict.request.note'),
                             json_extract(e.data,'$.verdict.request.finding.substance'),
                             json_extract(e.data,'$.verdict.request.evidence'),
                             json_extract(e.data,'$.detail')),
                    json_extract(a.route_binding_json,'$.harness'),
                    json_extract(a.route_binding_json,'$.model')
             FROM tasks t CROSS JOIN events e INDEXED BY events_kind
             LEFT JOIN task_attempts a ON a.attempt_id=json_extract(e.data,'$.scope.attempt_id')
             WHERE t.id=?1 AND e.ts>=t.created_at
               AND e.kind IN ('task.done_submitted','task.checks_red','task.false_done',
                   'task.step_rejected','task.verdict_recorded','task.blocked_submitted',
                   'task.gate_approved','task.paused','task.owner_resumed','task.edited',
                   'task.step_merged','task.cancelled')
               AND COALESCE(json_extract(e.data,'$.scope.task'),
                            json_extract(e.data,'$.task_id'))=t.id
             ORDER BY e.seq DESC LIMIT ?2"
        ));
        let mut rows = db!(statement.query(params![task_id, MAX_TASK_STEPS]));
        let mut steps = Vec::new();
        while let Some(row) = db!(rows.next()) {
            let kind: String = db!(row.get(1));
            let verdict: Option<String> = db!(row.get(2));
            let text: Option<String> = db!(row.get(3));
            steps.push(core::api::TaskStep {
                at_ms: db!(row.get(0)),
                kind: match (kind.as_str(), verdict.as_deref()) {
                    ("task.done_submitted", _) => Kind::Submitted,
                    ("task.verdict_recorded", Some("accept")) => Kind::Accepted,
                    ("task.verdict_recorded", Some("reject")) => Kind::ChangesAsked,
                    ("task.verdict_recorded", _) => Kind::Analysed,
                    ("task.blocked_submitted", _) => Kind::Blocked,
                    ("task.gate_approved", _) => Kind::Approved,
                    ("task.paused", _) => Kind::Stopped,
                    ("task.owner_resumed", _) => Kind::Continued,
                    ("task.edited", _) => Kind::Edited,
                    ("task.step_merged", _) => Kind::Merged,
                    ("task.cancelled", _) => Kind::Discarded,
                    _ => Kind::ChecksFailed,
                },
                text: text.map(|text| secrets.redact_bounded(&text, MAX_TASK_STEP_BYTES)),
                harness: db!(row.get(4)),
                model: db!(row.get(5)),
            });
        }
        steps.reverse();
        Ok(steps)
    }
}

fn task_work_on(
    conn: &Connection,
    task: &str,
    secrets: &core::SecretPolicy,
) -> Result<core::api::TaskWork> {
    let (mut work, attempt): (_, Option<String>) = db!(conn.query_row(
        "SELECT t.updated_at,json_extract(a.route_binding_json,'$.harness'),
                json_extract(a.route_binding_json,'$.model'),a.role,
                COALESCE(a.status IN ('starting','running'),0),a.created_at,a.attempt_id
         FROM tasks t LEFT JOIN task_attempts a ON a.attempt_id=(
             SELECT n.attempt_id FROM task_attempts n WHERE n.task_id=t.id
             ORDER BY n.status IN ('starting','running') DESC,n.created_at DESC LIMIT 1)
         WHERE t.id=?1",
        [task],
        |row| {
            let role: Option<String> = row.get(3)?;
            Ok((
                core::api::TaskWork {
                    changed_at_ms: row.get(0)?,
                    harness: row.get(1)?,
                    model: row.get(2)?,
                    role: role.map(|_| read_enum(row, 3)).transpose()?,
                    running: row.get(4)?,
                    started_at_ms: row.get(5)?,
                    message: None,
                },
                row.get(6)?,
            ))
        },
    ));
    if work.running
        && let Some(attempt) = attempt
    {
        let text: Option<String> = db!(conn
            .query_row(
                "SELECT text FROM (
                   SELECT * FROM (SELECT seq,json_extract(data,'$.request.text') AS text FROM events
                     WHERE kind='task.note_submitted'
                       AND json_extract(data,'$.scope.attempt_id')=?1 ORDER BY seq DESC LIMIT 1)
                   UNION ALL
                   SELECT * FROM (SELECT seq,json_extract(data,'$.text') AS text FROM events
                     WHERE task_id=?2 AND attempt_id=?1 AND +kind='message.completed'
                       AND family IN ('turn','message','tool','request')
                     ORDER BY +seq DESC LIMIT 1))
                 WHERE text IS NOT NULL ORDER BY seq DESC LIMIT 1",
                params![attempt, task],
                |row| row.get(0),
            )
            .optional());
        if let Some(text) = text {
            work.set_message(&text, secrets);
        }
    }
    Ok(work)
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
    if definition.kind != TaskKind::Change {
        return require_registered_task_project(conn, &definition.project_id);
    }
    require_nonempty(&definition.project_id, "Task Project ID")?;
    let project = crate::projects::project_registration_tx(conn, &definition.project_id)?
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
            Ok((read_summary(row)?, row.get(14)?))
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
        exported_oid: row.get(11)?,
        project_id: row.get(12)?,
        journal_oid: row.get(13)?,
        title: None,
        work: None,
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

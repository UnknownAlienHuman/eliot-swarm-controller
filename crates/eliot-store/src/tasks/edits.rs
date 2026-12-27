use super::*;

/// Card projection, not part of a caller-supplied definition or its digest.
pub struct TaskRequestHistory {
    pub original: Option<String>,
    pub editor: String,
}

impl Store {
    pub fn task_request_history(&self, task: &str, rev: i64) -> Result<Option<TaskRequestHistory>> {
        self.ensure_committed_reads()?;
        task_request_history_on(&self.connection, task, rev)
    }
}

pub(crate) fn task_request_history_on(
    db: &Connection,
    task: &str,
    rev: i64,
) -> Result<Option<TaskRequestHistory>> {
    if rev == 1 {
        return Ok(None);
    }
    let original = db!(db
        .query_row(
            "SELECT json_extract(definition,'$.source_request') FROM export_pending
             WHERE task_id=?1 AND rev=1",
            [task],
            |row| row.get(0),
        )
        .optional());
    // Delegated edits also have an 'owner' receipt for rollback. Only local
    // Owner controls have a journal position. Match the applied revision, not
    // a later pending/rejected edit whose response still names the same rev.
    let editor: Option<String> = db!(db.query_row(
        "SELECT CASE
           WHEN a.control_seq IS NOT NULL THEN 'Owner'
           WHEN a.method='task.plan' AND a.principal GLOB 'attempt:*' THEN 'Manager ' || a.principal
           WHEN a.principal GLOB 'attempt:*' OR a.principal GLOB 'analysis:*' THEN 'Analyst ' || a.principal
           ELSE COALESCE('Project manager ' || m.principal,
             (SELECT 'Remote manager ' || json_extract(e.data,'$.identity_sha256')
              FROM events e WHERE e.kind='remote.mutation'
                AND e.ts=a.created_at AND json_extract(e.data,'$.request_id')=a.id
                AND json_extract(e.data,'$.method')=a.method),
             'Unknown') END
         FROM task_admissions a LEFT JOIN task_admissions m
           ON m.id='task-manager-attribution/' || a.id AND m.method=?3 AND m.task_id=a.task_id
         WHERE a.task_id=?1 AND (
           (a.method='task.edit'
            AND COALESCE(json_extract(a.receipt,'$.response.rev'),json_extract(a.receipt,'$.rev'))=?2
            AND COALESCE(json_extract(a.receipt,'$.response.edit_disposition'),
                         json_extract(a.receipt,'$.edit_disposition'),'applied_revision')='applied_revision')
           OR (a.method='task.plan' AND json_extract(a.receipt,'$.receipt.rev')=?2
               AND json_extract(a.receipt,'$.receipt.status')='applied_revision'))",
        params![task, rev, LOCAL_MANAGER_ATTRIBUTION],
        |row| row.get(0),
    ).optional());
    Ok(Some(TaskRequestHistory {
        original,
        editor: editor.unwrap_or_else(|| "Unknown".to_owned()),
    }))
}

/// A retained Task admission row with its bound method and task. Only
/// task.edit rows carry a decoded mutation response: deferred receipts wrap
/// it beside the original request while immediate ones store it bare, and
/// other methods keep their own receipt shapes.
pub struct TaskEditReceipt {
    pub method: String,
    pub task_id: String,
    pub response: Option<TaskMutationResponse>,
    field_intent: Option<String>,
}

impl TaskEditReceipt {
    pub fn require_field_intent(&self, task_id: &str, fingerprint: &str) -> Result<()> {
        if self.method != "task.edit" || self.task_id != task_id {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Task operation ID belongs to another method or Task",
            ));
        }
        match self.field_intent.as_deref() {
            Some(retained) if retained == fingerprint => Ok(()),
            Some(_) => Err(Error::new(
                ErrorCode::IdConflict,
                "Task operation ID belongs to different original edit fields",
            )),
            None => Err(Error::new(
                ErrorCode::SourceIntegrity,
                "The original Task edit fields cannot be verified. Read the existing receipt with task.edit.get without a field intent; do not repeat this edit.",
            )),
        }
    }
}

impl Store {
    /// Read one retained Task admission receipt by mutation id for exact
    /// retry. The caller verifies the bound method and task.
    pub fn task_edit_receipt(&self, id: &str) -> Result<Option<TaskEditReceipt>> {
        self.ensure_committed_reads()?;
        task_edit_receipt_on(&self.connection, id)
    }
}

pub(crate) fn task_edit_receipt_on(db: &Connection, id: &str) -> Result<Option<TaskEditReceipt>> {
    let row: Option<(String, String, String)> = db
        .query_row(
            "SELECT method, task_id, receipt FROM task_admissions WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((method, task_id, receipt)) = row else {
        return Ok(None);
    };
    let (response, field_intent) = if method == "task.edit" {
        let value: Value = decode(&receipt)?;
        let field_intent = value
            .get("field_intent_v1")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let response = value.get("response").cloned().unwrap_or(value);
        let response = serde_json::from_value(response).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Task admission receipt is invalid",
            )
        })?;
        (Some(response), field_intent)
    } else {
        (None, None)
    };
    Ok(Some(TaskEditReceipt {
        method,
        task_id,
        response,
        field_intent,
    }))
}

pub(crate) fn validate_task_edit_on(
    tx: &Transaction<'_>,
    request: &TaskEditRequest,
    task: &TaskSummary,
) -> Result<()> {
    request.validate()?;
    if request.expected_rev != task.rev {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            format!(
                "Task revision is {}; read the current definition before editing",
                task.rev
            ),
        ));
    }
    if !matches!(
        task.status,
        TaskStatus::Ready | TaskStatus::Claimed | TaskStatus::Running | TaskStatus::Held
    ) {
        return Err(Error::new(
            ErrorCode::TransitionNotAllowed,
            "Only ready, claimed, running, or held Tasks can be edited here",
        ));
    }
    if request.definition.mode != task.mode {
        return Err(Error::invalid_field(
            "definition.mode",
            "existing Task mode",
        ));
    }
    let binds_project = request.definition.project_id != task.project_id;
    if binds_project && (!task.project_id.is_empty() || task.status != TaskStatus::Ready) {
        return Err(Error::invalid_field(
            "definition.project_id",
            "immutable registered Project ID",
        ));
    }
    if binds_project
        || (task.kind != TaskKind::Change && request.definition.kind == TaskKind::Change)
    {
        require_task_definition_project_on(tx, &request.definition)?;
    }
    check_dependencies(tx, &task.task_id, &request.definition.depends)
}

pub(crate) fn task_dependencies_on(conn: &Connection, task: &str) -> Result<Vec<String>> {
    let raw: String = db!(conn
        .query_row("SELECT depends FROM tasks WHERE id=?1", [task], |row| row
            .get(0),));
    decode(&raw)
}

pub(crate) fn pending_dependency_edit_on(
    conn: &Connection,
    task: &str,
    edit_id: &str,
) -> Result<Option<TaskEditRequest>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(receipt,'$.request') FROM task_admissions
         WHERE task_id=?1 AND (principal='owner' OR substr(principal,1,14)='remote_access:')
           AND method='task.edit' AND id=?2
           AND json_extract(receipt,'$.gate.subject.kind')='dependency'
           AND json_extract(receipt,'$.response.edit_disposition')='accepted_pending'",
            params![task, edit_id],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    raw.as_deref().map(decode).transpose()
}

pub(crate) fn dependency_task_gate_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskGateView>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(a.receipt,'$.gate')
         FROM tasks t JOIN task_admissions a ON a.id=t.pending_edit_id AND a.task_id=t.id
         WHERE t.id=?1 AND (a.principal='owner' OR substr(a.principal,1,14)='remote_access:')
           AND a.method='task.edit'
           AND json_extract(a.receipt,'$.gate.subject.kind')='dependency'",
            [task],
            |row| row.get(0),
        )
        .optional());
    raw.as_deref().map(decode).transpose()
}

pub(crate) fn sync_dependency_gate_closed_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<()> {
    crate::tasks::sync_task_notice_tx(tx, &format!("task-dependency:{task}"), None, now)
}

pub(super) fn retire_dependency_gate_tx(
    tx: &Transaction<'_>,
    task: &str,
    status: TaskStatus,
    now: i64,
) -> Result<()> {
    let Some(gate) = dependency_task_gate_on(tx, task)? else {
        return Ok(());
    };
    let summary = task_summary(tx, task)?;
    finish_dependency_edit_tx(
        tx,
        task,
        &TaskMutationResponse {
            id: gate.id,
            task_id: summary.task_id,
            rev: gate.rev,
            status,
            held_reason: (status == TaskStatus::Held)
                .then_some(summary.held_reason)
                .flatten(),
            plan_ready: summary.plan_ready,
            edit_disposition: Some(if status == TaskStatus::Cancelled {
                core::api::TaskEditDisposition::SuppressedByCancel
            } else {
                core::api::TaskEditDisposition::Rejected
            }),
        },
    )?;
    sync_dependency_gate_closed_tx(tx, task, now)
}

/// Preflight may fail before creating a Step. An open Step (including a
/// shared train send) always retains ownership until reconciliation.
pub(crate) fn held_publication_settled_tx(tx: &Transaction<'_>, task: &str) -> Result<bool> {
    let reason: Option<String> = db!(tx.query_row(
        "SELECT CASE WHEN status='held' THEN
            CASE WHEN held_reason='blocked:owner_stop' THEN held_reason_before ELSE held_reason END
         END FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    ));
    Ok(reason
        .as_deref()
        .is_some_and(core::TaskExecutionState::publication_verdict)
        && !task_has_open_integration_tx(tx, task)?)
}

pub(crate) fn task_has_open_integration_tx(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM integration_steps s WHERE kind NOT IN ('cleanup','checkpoint_branch')
         AND state IN ('planned','sending','unknown') AND (task_id=?1 OR (
             kind='push_main' AND state<>'planned' AND EXISTS(
             SELECT 1 FROM json_each(s.input,'$.train.members')
             WHERE json_extract(value,'$.candidate.author.task')=?1))))",
        [task],
        |row| row.get(0),
    )))
}

pub(crate) fn task_pending_kind_tx(tx: &Connection, task: &str, kind: &str) -> Result<bool> {
    Ok(db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM json_each(pending)
             WHERE json_extract(value,'$.kind')=?2) FROM tasks WHERE id=?1",
        params![task, kind],
        |row| row.get(0),
    )))
}

pub(crate) fn is_owner_stop(item: &Value) -> bool {
    item.as_str()
        .or_else(|| item.get("kind").and_then(Value::as_str))
        == Some("owner_stop")
}

pub(crate) fn task_pending_edit_id_tx(tx: &Connection, task: &str) -> Result<Option<String>> {
    Ok(db!(tx.query_row(
        "SELECT pending_edit_id FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    )))
}

pub(crate) fn integration_control_pending(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT pending_edit_id IS NOT NULL OR EXISTS(
            SELECT 1 FROM json_each(t.pending)
             WHERE CASE WHEN type='object' THEN json_extract(value,'$.kind') ELSE value END
                 IN ('cancel','owner_stop'))
         FROM tasks t WHERE id=?1",
        [task],
        |row| row.get(0),
    )))
}

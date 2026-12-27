use super::*;

pub struct TaskExport {
    pub history: Option<TaskRequestHistory>,
    pub task_id: String,
    pub rev: i64,
    pub parent_rev: Option<i64>,
    pub parent_oid: Option<String>,
    pub definition: TaskDefinition,
}

pub enum TaskExportReadiness {
    AwaitingAck,
    Ready(Box<TaskExport>),
    Exhausted,
}

pub struct TaskExportNotice {
    pub task_id: String,
    pub rev: i64,
    pub id: String,
    pub reason: String,
}

impl Store {
    /// Fetch one oldest pending revision per Task. Advance the cursor even if
    /// one repository operation fails, so it cannot starve other Tasks.
    pub fn next_task_export(
        &self,
        after: &str,
        retry_blocked: bool,
    ) -> Result<TaskExportReadiness> {
        self.ensure_writer_healthy()?;
        if self.pending_task_control(None)?.is_some() {
            return Ok(TaskExportReadiness::AwaitingAck);
        }
        let row = self.task_export_row(after, retry_blocked, |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get::<_, String>(4)?,
            ))
        })?;
        match row {
            Some((task_id, rev, parent_rev, parent_oid, definition)) => {
                Ok(TaskExportReadiness::Ready(Box::new(TaskExport {
                    history: self.task_request_history(&task_id, rev)?,
                    task_id,
                    rev,
                    parent_rev,
                    parent_oid,
                    definition: decode(&definition)?,
                })))
            }
            None => Ok(TaskExportReadiness::Exhausted),
        }
    }

    /// Fast path only: a false result still needs normal writer admission.
    pub fn task_exports_exhausted(&self, after: &str, retry_blocked: bool) -> Result<bool> {
        let _snapshot = self.begin_projection()?;
        if self.pending_task_control(None)?.is_some() {
            return Ok(false);
        }
        Ok(self
            .task_export_row(after, retry_blocked, |_| Ok(()))?
            .is_none())
    }

    fn task_export_row<T>(
        &self,
        after: &str,
        retry_blocked: bool,
        read: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Option<T>> {
        self.connection.query_row(
            "SELECT p.task_id,p.rev,p.parent_rev,parent.exported_oid,p.definition
              FROM export_pending p
              LEFT JOIN export_pending parent ON parent.task_id=p.task_id AND parent.rev=p.parent_rev
              WHERE p.task_id>?1 AND p.exported_oid IS NULL
                AND (p.parent_rev IS NULL OR parent.exported_oid IS NOT NULL)
                AND (?2 OR p.blocked_reason IS NULL) ORDER BY p.task_id,p.rev LIMIT 1",
            params![after,retry_blocked], read,
        ).optional().map_err(sql_error!())
    }

    pub fn record_task_export(&mut self, task_id: &str, rev: i64, oid: &str) -> Result<()> {
        if !is_git_oid(oid) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task export returned an invalid commit ID",
            ));
        }
        self.task_write(|tx| {
            db!(tx.execute("UPDATE export_pending SET exported_oid=?3,blocked_reason=NULL,
                notice_id=NULL,notice_applied=0 WHERE task_id=?1 AND rev=?2 AND exported_oid IS NULL",
                params![task_id,rev,oid]));
            Ok(())
        })
    }

    pub fn block_task_export(
        &mut self,
        task_id: &str,
        rev: i64,
        reason: &str,
        notice_id: &str,
    ) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE export_pending SET blocked_reason=?3,notice_id=?4
                WHERE task_id=?1 AND rev=?2 AND exported_oid IS NULL AND blocked_reason IS NULL",
                params![task_id, rev, reason, notice_id]
            ));
            Ok(())
        })
    }

    pub fn next_task_export_notice(&self, after: &str) -> Result<Option<TaskExportNotice>> {
        self.ensure_committed_reads()?;
        // A control can commit after the export pass and before notice delivery.
        if self.pending_task_control(None)?.is_some() {
            return Ok(None);
        }
        self.connection
            .query_row(
                "SELECT task_id,rev,notice_id,blocked_reason FROM export_pending
             WHERE task_id>?1 AND blocked_reason IS NOT NULL AND notice_applied=0
             ORDER BY task_id,rev LIMIT 1",
                [after],
                |row| {
                    Ok(TaskExportNotice {
                        task_id: row.get(0)?,
                        rev: row.get(1)?,
                        id: row.get(2)?,
                        reason: row.get(3)?,
                    })
                },
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn acknowledge_task_export_notice(&mut self, notice: &TaskExportNotice) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute("UPDATE export_pending SET notice_applied=1 WHERE task_id=?1 AND rev=?2 AND notice_id=?3",
                params![notice.task_id,notice.rev,notice.id]));
            Ok(())
        })
    }
}

pub(super) fn insert_revision(
    tx: &Transaction<'_>,
    id: &str,
    rev: i64,
    parent_rev: Option<i64>,
    definition: &TaskDefinition,
) -> Result<()> {
    db!(tx.execute(
        "INSERT INTO export_pending(task_id,rev,parent_rev,definition) VALUES (?1,?2,?3,?4)",
        params![id, rev, parent_rev, encode_json(definition)?],
    ));
    Ok(())
}

#[cfg(test)]
#[test]
fn task_export_idle_probe_observes_commit_and_ack() {
    crate::store_regression_tests::register_test_harness_metadata();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("eliot.db");
    let mut writer = Store::open(&path).unwrap();
    let checkout = root.to_string_lossy().into_owned();
    writer
        .upsert_project_registration(
            "owner",
            &crate::ProjectRegistrationInput {
                id: "fixture".into(),
                checkout: checkout.clone(),
                repo_common_dir: checkout,
                git: None,
                profiles: vec![],
                actions: vec![],
            },
            10,
        )
        .unwrap();
    let readers = crate::ProjectionReaders::new(path);
    let exhausted = || {
        readers
            .read(|store| store.task_exports_exhausted("", false))
            .unwrap()
    };
    assert!(exhausted());
    let task = ulid::Ulid::generate().to_string();
    let definition: TaskDefinition = serde_json::from_value(serde_json::json!({
        "project_id": "fixture", "source_request": "fixture", "goal": "fixture",
        "criteria": ["C1: fixture"], "scope": [], "kind": "report"
    }))
    .unwrap();
    let tx = writer.connection.unchecked_transaction().unwrap();
    tx.execute(
        "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
               project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
               counters,created_at,updated_at)
         VALUES (?1,1,0,'held','fixture','[]','report','direct',0,'[]',
                 'fixture',?1,1,0,0,'{}',10,10)",
        [&task],
    )
    .unwrap();
    insert_revision(&tx, &task, 1, None, &definition).unwrap();
    assert!(exhausted());
    tx.commit().unwrap();
    assert!(!exhausted());
    let TaskExportReadiness::Ready(row) = writer.next_task_export("", false).unwrap() else {
        panic!("committed revision was not selected");
    };
    assert_eq!(row.definition, definition);
    writer
        .record_task_export(&task, 1, &"1".repeat(40))
        .unwrap();
    assert!(exhausted());
    writer
        .connection
        .execute(
            "INSERT INTO task_admissions(id,principal,method,digest,task_id,receipt,created_at,
                                     control_seq,control_record)
         VALUES ('fixture-ack','owner','task.edit','fixture',?1,'{}',10,1,'{}')",
            [&task],
        )
        .unwrap();
    assert!(!exhausted());
    assert!(matches!(
        writer.next_task_export("", false).unwrap(),
        TaskExportReadiness::AwaitingAck
    ));
    drop(readers);
    drop(writer);
    temp.close().unwrap();
}

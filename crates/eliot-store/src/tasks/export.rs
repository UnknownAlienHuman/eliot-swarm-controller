use super::*;

pub struct TaskExport {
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
        let row = self.connection.query_row(
            "SELECT p.task_id,p.rev,p.parent_rev,parent.exported_oid,p.definition
              FROM export_pending p
              LEFT JOIN export_pending parent ON parent.task_id=p.task_id AND parent.rev=p.parent_rev
              WHERE p.task_id>?1 AND p.exported_oid IS NULL
                AND (p.parent_rev IS NULL OR parent.exported_oid IS NOT NULL)
                AND (?2 OR p.blocked_reason IS NULL) ORDER BY p.task_id,p.rev LIMIT 1",
            params![after,retry_blocked], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get::<_, String>(4)?)),
        ).optional().map_err(sql_error!())?;
        match row {
            Some((task_id, rev, parent_rev, parent_oid, definition)) => {
                Ok(TaskExportReadiness::Ready(Box::new(TaskExport {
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

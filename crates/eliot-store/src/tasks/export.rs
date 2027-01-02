use super::*;

pub struct TaskExport {
    pub task_id: String,
    pub rev: i64,
    pub parent_oid: Option<String>,
    pub recorded_at: i64,
    pub file: TaskExportFile,
}

pub enum TaskExportFile {
    Card(Box<TaskDefinition>, Option<TaskRequestHistory>, String),
    Journal(String, String),
}

impl Store {
    pub fn next_task_export(&self, after: &str) -> Result<Option<TaskExport>> {
        self.ensure_committed_reads()?;
        // Both arms seek only unpublished rows. A journal follows the last definition.
        let row = db!(self.connection.query_row(
            &format!("WITH next AS (
                SELECT task_id,rev,0 AS journal FROM export_pending
                  WHERE exported_oid IS NULL AND task_id>?1
                UNION ALL
                SELECT id,rev,1 FROM tasks
                  WHERE status IN ('done','cancelled') AND journal_oid IS NULL AND id>?1
                ORDER BY 1,2,3 LIMIT 1
             )
             SELECT t.id,p.rev,CASE WHEN n.journal THEN p.exported_oid ELSE prev.exported_oid END,
               CASE WHEN n.journal THEN t.updated_at ELSE coalesce(p.recorded_at,t.created_at) END,
               CASE WHEN n.journal THEN t.status ELSE coalesce({REVISION_AUTHOR},'Task '||t.parent,'Swarm') END,
               CASE WHEN NOT n.journal THEN p.definition END,
               CASE WHEN n.journal AND t.status='done' THEN
                 coalesce('Merge: '||t.merged_oid||char(10),'')||
                 coalesce('Candidate: '||json_extract(t.result,'$.commit')||char(10),'')||
                 char(10)||coalesce(json_extract(t.result,'$.artifact'),json_extract(t.result,'$.explanation'),
                   json_extract(e.data,'$.request.text'),'')||char(10) ELSE '' END
             FROM next n JOIN tasks t ON t.id=n.task_id
             JOIN export_pending p ON p.task_id=t.id AND p.rev=n.rev
             LEFT JOIN export_pending prev ON prev.task_id=t.id AND prev.rev=p.parent_rev
             LEFT JOIN task_admissions a ON a.id=CASE WHEN t.parent IS NULL THEN t.id ELSE (
               SELECT id FROM task_admissions WHERE task_id=t.parent AND method IN ('task.plan','task.edit')
                 AND (t.id IN (SELECT value FROM json_each(receipt,'$.receipt.child_ids'))
                   OR json_extract(receipt,'$.edit_disposition.follow_up_task_id')=t.id
                   OR json_extract(receipt,'$.response.edit_disposition.follow_up_task_id')=t.id)
             ) END
             LEFT JOIN events e ON e.seq=t.done_seq AND e.kind='task.done_submitted'"),
            [after], |r| Ok((r.get::<_,String>(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,
                r.get::<_,Option<String>>(5)?,r.get(6)?))
        ).optional());
        let Some((task_id, rev, parent_oid, recorded_at, label, definition, journal)) = row else {
            return Ok(None);
        };
        let file = match definition {
            Some(raw) => TaskExportFile::Card(
                decode(&raw)?,
                self.task_request_history(&task_id, rev)?,
                label,
            ),
            None => TaskExportFile::Journal(label, journal),
        };
        Ok(Some(TaskExport {
            task_id,
            rev,
            parent_oid,
            recorded_at,
            file,
        }))
    }

    pub fn record_task_export(&mut self, item: &TaskExport, oid: &str) -> Result<()> {
        self.task_write(|tx| {
            let sql = if matches!(item.file, TaskExportFile::Journal(..)) {
                "UPDATE tasks SET journal_oid=?3 WHERE id=?1 AND rev=?2"
            } else {
                "UPDATE export_pending SET exported_oid=?3 WHERE task_id=?1 AND rev=?2"
            };
            db!(tx.execute(sql, params![item.task_id, item.rev, oid]));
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
        "INSERT INTO export_pending(task_id,rev,parent_rev,definition,recorded_at)
         SELECT id,?2,?3,?4,updated_at FROM tasks WHERE id=?1",
        params![id, rev, parent_rev, encode_json(definition)?],
    ));
    Ok(())
}

DROP INDEX export_pending_unnotified;
ALTER TABLE export_pending DROP COLUMN blocked_reason;
ALTER TABLE export_pending DROP COLUMN notice_id;
ALTER TABLE export_pending DROP COLUMN notice_applied;
ALTER TABLE export_pending ADD COLUMN recorded_at INTEGER;
CREATE INDEX task_revision_authors ON task_admissions(task_id)
    WHERE method IN ('task.plan','task.edit');

ALTER TABLE tasks ADD COLUMN journal_oid TEXT;
CREATE INDEX tasks_pending_journal ON tasks(id)
    WHERE status IN ('done','cancelled') AND journal_oid IS NULL;

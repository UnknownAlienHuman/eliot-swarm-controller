ALTER TABLE vars DROP COLUMN version;
ALTER TABLE vars DROP COLUMN note;
DROP INDEX claims_expiry;
DELETE FROM claims WHERE expires_at <= unixepoch('now') * 1000;
ALTER TABLE claims DROP COLUMN expires_at;
ALTER TABLE claims DROP COLUMN note;
ALTER TABLE claims DROP COLUMN created_at;
DROP TABLE task_paths;

CREATE VIEW working_agents AS
SELECT g.id, g.generation, g.name, g.workspace, g.project, g.project_scope, g.task_id,
       CASE WHEN g.task_role='executor' THEN t.scope END AS scope
FROM agents g LEFT JOIN tasks t ON t.id=g.task_id
WHERE g.state NOT IN ('stopped','failed','lost')
  AND (g.task_id IS NULL OR (t.current_attempt_id=g.attempt_id AND t.status NOT IN ('done','cancelled')));

CREATE VIEW working_files AS
SELECT a.*, path.value AS path
FROM working_agents a
JOIN events e ON e.seq=(
    SELECT seq FROM events WHERE agent=a.id AND generation=a.generation
      AND source='git' AND kind='git.changed' ORDER BY seq DESC LIMIT 1)
JOIN json_each(json_array(json_extract(e.data,'$.dirty'),json_extract(e.data,'$.committed_paths'))) part
JOIN json_tree(part.value) path
WHERE (path.key IN ('path','original_path') OR (part.key=1 AND path.type='text'))
  AND path.value IS NOT NULL AND path.value<>'.swarm/task.md'
  AND json_extract(e.data,'$.workspace')=a.workspace
  AND (NOT EXISTS (SELECT 1 FROM agents b WHERE b.workspace=a.workspace AND b.id<>a.id
                   AND b.state NOT IN ('stopped','failed','lost'))
       OR EXISTS (SELECT 1 FROM agent_edits d WHERE d.agent=a.id AND d.generation=a.generation
                  AND d.workspace=a.workspace AND d.path=path.value));

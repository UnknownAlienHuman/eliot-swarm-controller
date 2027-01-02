-- Preserve Owner decisions independently of the retired cleanup journal.
UPDATE workspaces AS w
SET outcome=json_set(coalesce(w.outcome,'{}'),'$.cleanup_gate',
    json_remove(json_extract(s.admissions,'$.gate.view'),'$.subject.step_id'))
FROM integration_steps s JOIN task_attempts a
  ON a.attempt_id=json_extract(s.input,'$.scope.attempt_id')
WHERE s.kind='cleanup' AND w.id=a.workspace_id AND w.phase='ready'
  AND json_extract(s.admissions,'$.gate.view') IS NOT NULL
  AND (s.state IN ('planned','sending','unknown') OR s.outcome='gate_rejected');

DELETE FROM integration_steps WHERE kind='cleanup';
DROP INDEX integration_steps_workspace_open;
DROP INDEX integration_steps_repo_open;
CREATE UNIQUE INDEX integration_steps_repo_open ON integration_steps(common_dir)
    WHERE state IN ('planned','sending','unknown')
      AND NOT (kind='push_main' AND state='planned' AND outcome IS 'gate_wait');

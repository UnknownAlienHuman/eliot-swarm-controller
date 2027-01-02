// Keep the predecessor until the new checkout is ready, except for an
// explicitly requested clean restart on the same bound branch.
pub(crate) fn task_workspace_cleanups() -> String {
    format!("
    SELECT a.task_id,a.attempt_id AS id,
           json_object('task',a.task_id,'gen',a.gen,'attempt_id',a.attempt_id,
                       'op_id',a.start_op_id,'rev',a.authorized_rev) AS scope_json
    FROM workspaces w JOIN task_attempts a ON a.workspace_id=w.id
    JOIN tasks t ON t.id=a.task_id
    WHERE w.agent IS NULL AND a.start_op_id IS NOT NULL
      AND (w.phase='ready' OR (w.phase='removed' AND a.role='executor'
          AND (a.task_id,a.gen) IN (SELECT task_id,generation FROM ({}))))
      AND (a.status IN ('stopped','parked') OR
           (a.status='lost' AND a.native_work='confirmed_absent'))
      AND json_extract(w.outcome,'$.cleanup_gate.state') IS NOT 'rejected'
      AND NOT (json_extract(w.outcome,'$.cleanup_gate.state') IS 'open'
           AND json_extract(w.outcome,'$.cleanup_gate.workflow_rev') IS
               (SELECT MAX(revision) FROM accepted_definitions WHERE kind='workflow'))
      AND NOT EXISTS (SELECT 1 FROM integration_steps p
          WHERE p.task_id=a.task_id AND p.gen=a.gen AND p.state IN ('planned','sending','unknown'))
      AND NOT EXISTS (SELECT 1 FROM check_runs r
          WHERE r.attempt_id=a.attempt_id AND r.status IN ('queued','running'))
      AND (t.status IN ('done','cancelled') OR (a.gen<t.gen
        AND NOT EXISTS (SELECT 1 FROM task_analysis_subjects s
            WHERE s.task_id=t.id AND s.closed_at IS NULL
              AND a.attempt_id IN (s.executor_attempt_id,s.analyst_attempt_id))
        AND (w.phase='removed' OR a.role<>'executor' OR EXISTS (
            SELECT 1 FROM task_attempts newer JOIN workspaces nw ON nw.id=newer.workspace_id
            WHERE newer.task_id=t.id AND newer.gen>a.gen AND newer.gen<=t.gen
              AND newer.role='executor' AND nw.phase='ready')
          OR EXISTS (
            SELECT 1 FROM task_attempts successor
            JOIN task_admissions launch ON launch.id=t.id AND launch.method='task.create_from_bound_launch'
            JOIN task_analysis_subjects s ON s.task_id=t.id AND s.executor_attempt_id=a.attempt_id
            WHERE successor.attempt_id=t.current_attempt_id AND successor.gen=t.gen
              AND successor.role='executor' AND successor.status='starting'
              AND successor.workspace_id IS NULL AND successor.authorized_rev=t.rev
              AND t.status IN ('claimed','running')
              AND w.requested_branch=json_extract(launch.receipt,'$.binding.branch')
              AND w.base_oid=coalesce(json_extract(launch.receipt,'$.binding.base_oid'),w.base_oid)
              AND s.gen>=a.gen AND s.gen<t.gen AND s.closed_at IS NOT NULL
              AND json_extract(s.verdict,'$.request.verdict')='restart_clean'
              AND (json_extract(s.verdict,'$.restart_clean_applied')=1 OR EXISTS (
                SELECT 1 FROM events e WHERE e.kind='task.analysis_resolved' AND e.ts=s.closed_at
                  AND json_extract(e.data,'$.scope.task')=t.id
                  AND json_extract(e.data,'$.verdict_id')=json_extract(s.verdict,'$.request.id')
                  AND json_extract(e.data,'$.status')='ready'))))))", crate::cleanup::TASK_REMOTE_RESOURCES)
}

pub(super) const TASK_MANAGER_CONTROLLER: &str = "task-controller";

pub(super) const TASK_MANAGER_ELIGIBLE: &str = "
    t.status='held' AND t.held_reason='children' AND t.mode='aggregate'
    AND t.plan_pending_id IS NULL AND NOT (json_extract(t.counters,'$.infra_retry.rev') IS t.rev
        AND json_extract(t.counters,'$.infra_retry.kind') IS 'children'
        AND (json_extract(t.counters,'$.infra_retry.next_at') IS NOT NULL
          OR json_extract(t.counters,'$.infra_retry.failed_profile') IS NOT NULL))
    AND NOT EXISTS(SELECT 1 FROM task_attempts a WHERE a.attempt_id=t.current_attempt_id
        AND a.status<>'stopped' AND (a.status<>'lost' OR a.native_work<>'confirmed_absent'))
    AND NOT EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.task_id=t.id
        AND i.kind IN ('start','stop') AND i.state IN ('sending','unknown'))";

pub(super) const TASK_MANAGER_CLAIM_OWNER: &str = "COALESCE((SELECT json_extract(definition,'$.gate.claim')
    FROM accepted_definitions WHERE kind='workflow' ORDER BY revision DESC LIMIT 1),'auto')='owner'";

pub(super) const TASK_MANAGER_AUTO_DUE: &str = "COALESCE((
    SELECT COALESCE(json_extract(definition,'$.plan.manager'),'auto')='auto'
       AND (COALESCE(json_extract(definition,'$.gate.claim'),'auto')<>'owner'
        OR json_extract(t.counters,'$.manager_wait.value.reason') IS NOT 'gate:manager_claim')
    FROM accepted_definitions WHERE kind='workflow' ORDER BY revision DESC LIMIT 1),1)";

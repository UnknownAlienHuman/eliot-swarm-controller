-- Keep pending work and the last refusal, not synthetic turns or their claims.
CREATE TABLE route_limits (
    scope TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    source TEXT,
    retry_at INTEGER,
    failures INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
UPDATE tasks SET provider_wait_scope = (
    SELECT mapped_scope FROM provider_holds WHERE scope=tasks.provider_wait_scope
) WHERE provider_wait_scope IN (SELECT scope FROM provider_holds WHERE mapped_scope IS NOT NULL);
INSERT OR REPLACE INTO route_limits
SELECT coalesce(mapped_scope,scope), iif(kind='breaker','outage',kind), json_remove(source,'$.model_mismatch'),
       CASE WHEN kind!='auth' THEN coalesce(retry_after,next_probe_at,updated_at) END,
       probe_attempts+1, updated_at
FROM provider_holds ORDER BY updated_at;
DROP TABLE provider_holds;
DROP TABLE provider_route_streaks;
DROP TABLE task_provider_cursor;
DROP INDEX events_task_provider_turn;
DROP TABLE harness_auth_holds;
DROP INDEX owner_inbox_hold_events;
ALTER TABLE commands DROP COLUMN probe;

-- Expired limits no longer block dispatch. Retain the count until real work succeeds.
CREATE VIEW provider_holds AS
SELECT scope,kind,source,retry_at,updated_at FROM route_limits
WHERE retry_at IS NULL OR retry_at > unixepoch('subsec') * 1000;

UPDATE writes SET result=json_set(result,'$.queued',json_object(
    'request',json_remove(q.request,'$.probe'),'parent_generation',q.parent_generation,
    'assignment_epoch',q.assignment_epoch,'remote_context',json(q.remote_context),
    'owner_process',json(q.owner_process),
    'owner_automation',json(iif(q.owner_automation,'true','false'))))
FROM launch_intents q WHERE writes.id=q.id;
DROP TABLE launch_intents;

UPDATE accepted_definitions SET definition=json_remove(definition,'$.probe') WHERE kind='routes' AND json_type(definition,'$.probe') IS NOT NULL;

UPDATE task_admissions SET receipt=json_remove(
    json_set(receipt,'$.replacement',json_extract(receipt,'$.gate_authority.replacement')),
    '$.gate_authority','$.replacement.basis','$.new_blocker_notice')
WHERE method='task.claim' AND (json_type(receipt,'$.gate_authority') IS NOT NULL OR json_type(receipt,'$.new_blocker_notice') IS NOT NULL);
UPDATE tasks SET gate_wait=json_remove(gate_wait,'$.basis','$.replacement.basis','$.decision_id')
WHERE json_extract(gate_wait,'$.subject.kind') IN ('claim','replace_executor');

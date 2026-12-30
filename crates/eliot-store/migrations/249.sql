-- Task attempts retain the assignment and branch. Agent
-- launch and recovery populate the ordinary Agent row after this upgrade.
ALTER TABLE agents ADD COLUMN task_id TEXT;
ALTER TABLE agents ADD COLUMN task_role TEXT;
ALTER TABLE agents ADD COLUMN attempt_id TEXT;
CREATE UNIQUE INDEX agents_attempt_id ON agents(attempt_id) WHERE attempt_id IS NOT NULL;

ALTER TABLE task_attempts ADD COLUMN history TEXT;
ALTER TABLE task_attempts ADD COLUMN start_op_id TEXT;
ALTER TABLE task_attempts ADD COLUMN stop_op_id TEXT;
ALTER TABLE task_attempts ADD COLUMN stop_reason TEXT;
ALTER TABLE task_attempts ADD COLUMN start_text TEXT;
ALTER TABLE task_attempts ADD COLUMN wip_json TEXT CHECK(wip_json IS NULL OR json_valid(wip_json));
ALTER TABLE task_attempts ADD COLUMN workspace_id TEXT REFERENCES workspaces(id);
ALTER TABLE task_attempts ADD COLUMN stop_proof_json TEXT
    CHECK(stop_proof_json IS NULL OR json_valid(stop_proof_json));

UPDATE task_attempts AS a SET
    history=(SELECT json_object('native_scope',c.native_scope,'native_ref',c.native_ref,
        'wips',json((SELECT json_group_array(json_patch(json_object(
            'scope',json(i.scope_json),'status',i.state,'proof_kind','process_exited',
            'settled_at_ms',i.updated_at,'parent_oid',i.wip_json->>'parent',
            'commit_oid',i.wip_json->>'commit','reference','refs/swarm/wip/'||(i.wip_json->>'commit')),
            json_object('scan',i.wip_json->'scan')) ORDER BY i.updated_at,i.op_id)
            FROM task_runtime_intents i WHERE i.task_id=a.task_id AND i.gen=a.gen
              AND i.attempt_id=a.attempt_id AND i.kind='stop' AND i.wip_json IS NOT NULL)),
        'sources',json((SELECT json_group_array(json_object('scope',json(i.scope_json),
            'cursor',i.source_cursor,'batch_id',i.source_last_batch_id,
            'digest_hex',CASE WHEN i.source_last_batch_digest IS NOT NULL THEN lower(hex(i.source_last_batch_digest)) END,
            'first_seq',i.source_last_batch_first_seq,'last_seq',i.source_last_batch_last_seq)
            ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC)
            FROM task_runtime_intents i WHERE i.task_id=a.task_id AND i.gen=a.gen
              AND i.attempt_id=a.attempt_id AND i.kind='start'
              AND (i.source_cursor IS NOT NULL OR i.source_last_batch_id IS NOT NULL))))
        FROM task_attempt_custody c WHERE c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id),
    workspace_id=(SELECT c.workspace_id FROM task_attempt_custody c
        WHERE c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id),
    stop_proof_json=(SELECT c.stop_proof_json FROM task_attempt_custody c
        WHERE c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id),
    start_op_id=(SELECT i.op_id FROM task_runtime_intents i
        WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id AND i.kind='start'
        ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1),
    start_text=(SELECT CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.continuation') END FROM task_runtime_intents i
        WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id AND i.kind='start'
        ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1),
    wip_json=(SELECT i.wip_json FROM task_runtime_intents i
        WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id AND i.wip_json IS NOT NULL
        ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1),
    stop_op_id=(SELECT i.op_id FROM task_runtime_intents i
        WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id AND i.kind='stop'
        ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1),
    stop_reason=(SELECT CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.reason') ELSE i.reason END FROM task_runtime_intents i
        WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id AND i.kind='stop'
        ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1);

-- Restart active assignments on the retained branch, not from the project head.
UPDATE task_attempts SET status='starting',stop_op_id=NULL,stop_reason=NULL,stop_proof_json=NULL,updated_at=unixepoch()*1000 WHERE status IN ('starting','running');
UPDATE tasks SET status='claimed',updated_at=unixepoch()*1000
 WHERE status='running' AND current_attempt_id IN
   (SELECT attempt_id FROM task_attempts WHERE role='executor' AND status='starting');

DROP VIEW task_custody_with_workspace;
DROP TABLE task_stop_callbacks;
DROP TABLE task_remote_runtimes;

DROP TABLE task_detector_steers;
DROP TABLE task_counter_observations;

-- Remove the runtime-intent FK while preserving the provider hold itself.
DROP INDEX provider_holds_probe_due;
DROP INDEX provider_holds_reset_due;
DROP INDEX provider_holds_mapped_scope;
DROP INDEX autonomy_fleet_provider_hold_age;
DROP INDEX provider_holds_task_probe;
CREATE TABLE provider_holds_v249 (
    scope TEXT PRIMARY KEY CHECK(length(scope)>0),
    kind TEXT NOT NULL CHECK(kind IN
        ('rate_limit','quota','auth','model_removed','model_mismatch','breaker','outage')),
    retry_after INTEGER CHECK(retry_after IS NULL OR retry_after>=0),
    probe_command TEXT REFERENCES commands(id),
    state TEXT NOT NULL CHECK(state IN ('held','probing')),
    updated_at INTEGER NOT NULL,
    next_probe_at INTEGER CHECK(next_probe_at IS NULL OR next_probe_at>=0),
    probe_attempts INTEGER NOT NULL DEFAULT 0 CHECK(probe_attempts>=0),
    probe_profile TEXT CHECK(probe_profile IS NULL OR length(probe_profile)>0),
    held_since INTEGER NOT NULL DEFAULT 0 CHECK(held_since>=0),
    automatic_probes INTEGER NOT NULL DEFAULT 0 CHECK(automatic_probes>=0),
    probe_outcome_unknown INTEGER NOT NULL DEFAULT 0 CHECK(probe_outcome_unknown IN (0,1)),
    attention_notified INTEGER NOT NULL DEFAULT 0 CHECK(attention_notified IN (0,1)),
    source TEXT,
    mapped_scope TEXT,
    task_only INTEGER NOT NULL DEFAULT 0 CHECK(task_only IN (0,1)),
    task_probe_op TEXT,
    CHECK((state='held' AND probe_command IS NULL)
       OR (state='probing' AND probe_command IS NOT NULL)),
    CHECK(task_probe_op IS NULL OR
       (task_only=1 AND state='held' AND next_probe_at IS NULL))
);
INSERT INTO provider_holds_v249(scope,kind,retry_after,probe_command,state,updated_at,
    next_probe_at,probe_attempts,probe_profile,held_since,automatic_probes,
    probe_outcome_unknown,attention_notified,source,mapped_scope,task_only,task_probe_op)
 SELECT scope,kind,retry_after,probe_command,state,updated_at,next_probe_at,probe_attempts,
    probe_profile,held_since,automatic_probes,probe_outcome_unknown,attention_notified,
    source,mapped_scope,task_only,task_probe_op FROM provider_holds;
DROP TABLE provider_holds;
ALTER TABLE provider_holds_v249 RENAME TO provider_holds;
CREATE INDEX provider_holds_probe_due ON provider_holds(next_probe_at,scope)
    WHERE next_probe_at IS NOT NULL;
CREATE INDEX provider_holds_reset_due ON provider_holds(retry_after,scope)
    WHERE retry_after IS NOT NULL AND state='held' AND kind IN ('rate_limit','quota');
CREATE INDEX provider_holds_mapped_scope ON provider_holds(mapped_scope)
    WHERE mapped_scope IS NOT NULL;
CREATE INDEX autonomy_fleet_provider_hold_age ON provider_holds(held_since,scope)
    WHERE state IN ('held','probing');
CREATE INDEX provider_holds_task_probe ON provider_holds(task_probe_op)
    WHERE task_probe_op IS NOT NULL;

DROP TABLE task_runtime_intents;
DROP TABLE task_attempt_custody;
CREATE VIEW task_custody_with_workspace AS
 SELECT a.task_id,a.gen,a.attempt_id,'task:'||a.attempt_id AS custody_namespace,
    NULL AS qualification_binding_json,NULL AS qualified_executable_json,
    json_extract(a.stop_proof_json,'$.identity') AS process_identity_json,
    g.native_scope,g.native_ref,g.active_turn AS turn_id,
    NULL AS turn_start_op_id,NULL AS turn_start_state,a.stop_proof_json,
    0 AS claim_deadline_rearmed,a.updated_at,a.workspace_id,
    w.workspace_json,coalesce(w.workspace_ready,0) AS workspace_ready,
    coalesce(w.workspace_state,'not_reserved') AS workspace_state,
    w.workspace_process_json,w.workspace_archive_oid
 FROM task_attempts a LEFT JOIN agents g ON g.attempt_id=a.attempt_id
 LEFT JOIN task_workspace_readback w ON w.id=a.workspace_id;

-- The two assignment boundaries are projections, not commands to dispatch.
CREATE VIEW task_assignment_history AS
 SELECT task_id,gen,attempt_id,authorized_rev AS rev,start_op_id AS op_id,
    'start' AS kind, CASE status WHEN 'starting' THEN 'planned' ELSE 'applied' END AS state,
    json_object('task',task_id,'gen',gen,'attempt_id',attempt_id,'op_id',start_op_id,'rev',authorized_rev) AS scope_json,
    NULL AS reason,created_at,updated_at,wip_json FROM task_attempts WHERE start_op_id IS NOT NULL
 UNION ALL
 SELECT task_id,gen,attempt_id,authorized_rev,stop_op_id,'stop',
    CASE WHEN stop_proof_json IS NULL THEN 'planned' ELSE 'confirmed_absent' END,
    json_object('task',task_id,'gen',gen,'attempt_id',attempt_id,'op_id',stop_op_id,'rev',authorized_rev),
    stop_reason,updated_at,updated_at,wip_json FROM task_attempts WHERE stop_op_id IS NOT NULL;

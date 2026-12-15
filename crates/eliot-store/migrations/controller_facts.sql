-- Receipts replace their pending payload at settlement. Keep the dependency
-- set attached to the original edit for subsequent delegated authorization.
ALTER TABLE task_admissions ADD COLUMN gate_depends TEXT;
UPDATE task_admissions AS a SET gate_depends=json_extract(e.data,'$.subject.depends')
FROM events e WHERE e.kind='task.dependency_proposed'
  AND a.id=json_extract(e.data,'$.id') AND a.task_id=json_extract(e.data,'$.task_id')
  AND a.method='task.edit';
UPDATE task_admissions SET gate_depends=json_extract(receipt,'$.gate.subject.depends')
WHERE method='task.edit' AND gate_depends IS NULL AND json_type(receipt,'$.gate')='object';

CREATE TABLE task_blockers (
    task_id TEXT NOT NULL, gen INTEGER NOT NULL, attempt_id TEXT NOT NULL,
    reason TEXT NOT NULL, rev INTEGER NOT NULL, detail TEXT NOT NULL,
    PRIMARY KEY(attempt_id,reason),
    FOREIGN KEY(task_id,gen,attempt_id) REFERENCES task_attempts(task_id,gen,attempt_id) ON DELETE CASCADE
) WITHOUT ROWID;
INSERT OR REPLACE INTO task_blockers
SELECT a.task_id,a.gen,a.attempt_id,json_extract(e.data,'$.reason'),
       json_extract(e.data,'$.scope.rev'),json_extract(e.data,'$.detail')
FROM events e JOIN task_attempts a ON a.attempt_id=json_extract(e.data,'$.scope.attempt_id')
 AND a.task_id=json_extract(e.data,'$.scope.task') AND a.gen=json_extract(e.data,'$.scope.gen')
WHERE e.kind='task.stop' AND e.source='daemon' AND json_extract(e.data,'$.reason') LIKE 'blocked:%'
  AND json_type(e.data,'$.detail')='text' AND json_type(e.data,'$.scope.rev')='integer'
ORDER BY e.seq;

-- Manager evidence is replayed in sequence order by the same writer as live facts.
ALTER TABLE tasks ADD COLUMN terminal_seq INTEGER;
ALTER TABLE tasks ADD COLUMN terminal_kind TEXT;
ALTER TABLE tasks ADD COLUMN terminal_rev INTEGER;
ALTER TABLE tasks ADD COLUMN terminal_gen INTEGER;
ALTER TABLE tasks ADD COLUMN rejected_review TEXT;
ALTER TABLE tasks ADD COLUMN rejected_review_rev INTEGER;
ALTER TABLE tasks ADD COLUMN rejected_acceptance TEXT;
ALTER TABLE tasks ADD COLUMN rejected_acceptance_rev INTEGER;
ALTER TABLE tasks ADD COLUMN rejected_acceptance_gen INTEGER;

-- The presence of a degraded release fences the legacy Windows fallback.
-- Account-only wakes have no generation and cannot prove custody.
CREATE TABLE generation_releases (
    agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    generation INTEGER NOT NULL, released_at INTEGER NOT NULL,
    exact INTEGER NOT NULL, restart_seq INTEGER,
    PRIMARY KEY(agent,generation)
) WITHOUT ROWID;
INSERT INTO generation_releases
SELECT agent,generation,max(ts),
       max(CASE WHEN json_extract(data,'$.orphan_possible')=0 AND json_extract(data,'$.reason')
           IN ('restart_custody_closed','owned_control_exit','owned_exit_os_closed') THEN 1 ELSE 0 END),
       max(CASE WHEN json_extract(data,'$.orphan_possible')=0
           AND json_extract(data,'$.reason')='restart_custody_closed' THEN seq END)
FROM events WHERE kind='capacity.released' AND source='daemon' AND generation IS NOT NULL
  AND agent IN (SELECT id FROM agents)
GROUP BY agent,generation;

-- A command Stop after the selected loss prevents restart even if the
-- command is later pruned. All later generations have higher event sequences.
ALTER TABLE agents ADD COLUMN command_stop_seq INTEGER NOT NULL DEFAULT 0;
UPDATE agents AS a SET command_stop_seq=s.seq FROM (
    SELECT agent,generation,max(seq) AS seq FROM events
    WHERE kind='agent.stopped' AND json_type(data,'$.command_id')='text'
    GROUP BY agent,generation
) s WHERE s.agent=a.id AND s.generation=a.generation;

ALTER TABLE commands ADD COLUMN interrupt_ack TEXT;
UPDATE commands AS c SET interrupt_ack=e.data FROM events e
WHERE e.kind='command.interrupt_acknowledged' AND e.source='daemon'
  AND c.id=json_extract(e.data,'$.command_id') AND c.turn_id=json_extract(e.data,'$.turn_id')
  AND c.target=e.agent AND c.generation=e.generation AND c.verb='interrupt'
  AND c.state IN ('dispatched','unknown')
  AND e.seq=(SELECT min(first.seq) FROM events first
             WHERE first.kind=e.kind AND first.source=e.source
               AND first.agent=e.agent AND first.generation=e.generation
               AND json_extract(first.data,'$.command_id')=c.id
               AND json_extract(first.data,'$.turn_id')=c.turn_id);

ALTER TABLE turns ADD COLUMN native_interrupted INTEGER NOT NULL DEFAULT 0;
UPDATE turns AS t SET native_interrupted=1 FROM events e
WHERE e.agent=t.agent AND e.generation=t.generation AND json_extract(e.data,'$.turn_id')=t.turn_id
  AND json_extract(e.data,'$.outcome')='interrupted'
  AND ((e.kind='turn.completed' AND e.source='stream' AND e.native_id IS NOT NULL)
    OR (e.kind='turn.resolved' AND e.source='daemon' AND json_extract(e.data,'$.resolution_source')='native'));

CREATE TABLE checks (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    rev INTEGER NOT NULL,
    gen INTEGER NOT NULL,
    attempt_id TEXT NOT NULL,
    subject_key TEXT NOT NULL,
    check_id TEXT NOT NULL,
    status TEXT NOT NULL,
    command TEXT NOT NULL,
    exit_code INTEGER,
    findings TEXT,
    reason TEXT,
    started_at INTEGER,
    finished_at INTEGER,
    job_id TEXT,
    cargo_target TEXT,
    process TEXT,
    tests_passed INTEGER,
    ci_receipt TEXT,
    FOREIGN KEY(task_id,gen,attempt_id) REFERENCES task_attempts(task_id,gen,attempt_id)
);

INSERT INTO checks
SELECT id,task_id,rev,gen,attempt_id,subject_key,check_id,status,command,
       exit_code,findings,reason,started_at,finished_at,
       CASE WHEN status!='superseded' OR json_extract(local_receipt,'$.cleanup_pending')
            THEN json_extract(local_receipt,'$.job_id') END,
       CASE WHEN status!='superseded' OR json_extract(local_receipt,'$.cleanup_pending')
            THEN json_extract(local_receipt,'$.cargo_cache_key') END,
       json_extract(local_receipt,'$.process'),
       json_extract(local_receipt,'$.completed.Passed.cargo_tests_passed'),ci_receipt
FROM check_runs ORDER BY attempt_n;
DROP TABLE check_runs;
ALTER TABLE checks RENAME TO check_runs;
CREATE INDEX check_runs_task ON check_runs(task_id,rev,check_id);
CREATE INDEX check_runs_pending ON check_runs(task_id,status)
    WHERE status IN ('queued','running');

-- Replace the opaque key with the checked commit wherever the range is still known.
UPDATE check_runs SET subject_key=coalesce(json_extract(t.result,'$.commit'),json_extract(t.result,'$.base_oid'))
FROM tasks t, json_each(t.result,'$.check_run_ids') ids
WHERE check_runs.id=ids.value AND check_runs.task_id=t.id;
UPDATE check_runs SET subject_key=s.new_oid
FROM integration_steps s, json_each(s.admissions,'$.check_runs') ids
WHERE s.kind='merge_test' AND s.new_oid IS NOT NULL AND check_runs.id=ids.value;

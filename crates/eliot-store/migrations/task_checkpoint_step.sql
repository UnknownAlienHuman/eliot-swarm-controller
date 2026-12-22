CREATE TABLE integration_steps_new (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    rev INTEGER NOT NULL,
    gen INTEGER NOT NULL,
    common_dir TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN
        ('merge_test','squash','push_main','cleanup','push_branch','pr','checkpoint_branch')),
    state TEXT NOT NULL CHECK(state IN ('planned','sending','unknown','done','failed','cancelled')),
    input TEXT NOT NULL CHECK(json_valid(input)
        AND (kind NOT IN ('cleanup','checkpoint_branch') OR json_type(input,'$.scope.attempt_id') IS 'text')),
    transport TEXT NOT NULL CHECK(json_valid(transport)),
    new_oid TEXT,
    admissions TEXT CHECK(admissions IS NULL OR json_valid(admissions)),
    sender_boot TEXT,
    sender_armed INTEGER NOT NULL DEFAULT 0,
    sender_started INTEGER NOT NULL DEFAULT 0,
    sender_process TEXT CHECK(sender_process IS NULL OR json_valid(sender_process)),
    outcome TEXT,
    observed_oid TEXT,
    updated_at INTEGER NOT NULL
) WITHOUT ROWID;
INSERT INTO integration_steps_new SELECT * FROM integration_steps;
DROP TABLE integration_steps;
ALTER TABLE integration_steps_new RENAME TO integration_steps;
CREATE UNIQUE INDEX integration_steps_repo_open ON integration_steps(common_dir)
    WHERE kind<>'cleanup' AND state IN ('planned','sending','unknown')
      AND NOT (kind='push_main' AND state='planned' AND outcome IS 'gate_wait');
CREATE UNIQUE INDEX integration_steps_workspace_open
    ON integration_steps(json_extract(input,'$.scope.attempt_id'))
    WHERE kind='cleanup' AND state IN ('planned','sending','unknown');
CREATE INDEX integration_steps_task ON integration_steps(task_id,rev,gen,updated_at);
CREATE INDEX integration_steps_parked ON integration_steps(common_dir,updated_at,id)
    WHERE kind='push_main' AND state='planned' AND outcome='gate_wait';

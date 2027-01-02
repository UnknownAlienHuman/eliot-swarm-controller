ALTER TABLE workspaces DROP COLUMN setup_index;
ALTER TABLE workspaces DROP COLUMN original_preparation;

UPDATE workspaces SET phase=CASE
    WHEN agent IS NULL THEN 'creating'
    WHEN json_extract(outcome,'$.stage')='removal' THEN 'removing'
    WHEN EXISTS (SELECT 1 FROM commands WHERE id=start_command_id
                 AND state IN ('accepted','queued')) THEN 'creating'
    ELSE 'failed' END
WHERE phase IN ('setup_ready','setup_running','unknown');

DROP VIEW task_workspace_readback;
CREATE VIEW task_workspace_readback AS
    SELECT id, json_object('project',project,'repo_path',repo_path,
        'repo_common_dir',repo_common_dir,'requested_branch',requested_branch,
        'base_ref',base_ref,'base_oid',base_oid,'worktree_path',worktree_path,
        'frozen_setup',json(frozen_setup),'handoff',json_extract(outcome,'$.handoff')) AS workspace_json,
        phase='ready' AS workspace_ready,
        CASE phase WHEN 'creating' THEN 'reserved' ELSE phase END AS workspace_state,
        process_json AS workspace_process_json,archive_oid AS workspace_archive_oid
    FROM workspaces WHERE agent IS NULL;

DROP TRIGGER assignment_commands_insert;
DROP TRIGGER assignment_commands_update;
DROP TRIGGER assignment_commands_delete;
DROP TRIGGER assignment_turns_insert;
DROP TRIGGER assignment_turns_update;
DROP TRIGGER assignment_turns_delete;
DROP INDEX commands_assignment_busy;
DROP INDEX commands_assignment_turn;
DROP VIEW assignment_busy_membership;
ALTER TABLE commands DROP COLUMN assignment_busy;
ALTER TABLE commands DROP COLUMN assignment_binding;
ALTER TABLE commands DROP COLUMN project_binding;
ALTER TABLE project_registrations DROP COLUMN interpreters;
ALTER TABLE project_registrations DROP COLUMN run_env;

-- Keep the organization view reading only registered checkouts.
ALTER TABLE project_registrations RENAME TO projects;
CREATE VIEW project_registrations AS
    SELECT *, COALESCE(publication_since,revision) AS publication_revision
    FROM projects WHERE checkout <> '';
DROP VIEW organization_membership_source;
CREATE VIEW organization_membership_source AS
    SELECT a.id AS agent, {group} AS project
    FROM agents a LEFT JOIN chat_organization o ON o.agent = a.id;

ALTER TABLE projects ADD COLUMN name TEXT;
ALTER TABLE projects ADD COLUMN shared_workspace INTEGER NOT NULL DEFAULT 0;
ALTER TABLE projects ADD COLUMN command_guards TEXT;
ALTER TABLE projects ADD COLUMN policy TEXT;
ALTER TABLE projects ADD COLUMN manager INTEGER;
ALTER TABLE projects ADD COLUMN manager_generation INTEGER;
ALTER TABLE projects ADD COLUMN epoch INTEGER NOT NULL DEFAULT 0;
ALTER TABLE projects ADD COLUMN start_command TEXT;
ALTER TABLE projects ADD COLUMN workspace_path TEXT;
ALTER TABLE projects ADD COLUMN remote_manager TEXT;
ALTER TABLE projects ADD COLUMN remote_anchor INTEGER REFERENCES agents(id);
ALTER TABLE projects ADD COLUMN remote_anchor_generation INTEGER;
ALTER TABLE projects ADD COLUMN transfer_intent TEXT;
ALTER TABLE projects ADD COLUMN saved_context TEXT;
ALTER TABLE projects ADD COLUMN launch_command TEXT;

-- Removing a checkout revokes access, but its manager and epoch survive.
INSERT INTO projects(id,checkout,repo_common_dir,profiles,actions)
    SELECT project,'','','[]','[]' FROM project_assignments
    WHERE project NOT IN (SELECT id FROM projects);
UPDATE projects SET
    (manager,manager_generation,epoch,start_command,workspace_path,
     remote_manager,remote_anchor,remote_anchor_generation) =
    (a.manager,a.manager_generation,a.epoch,a.start_command,a.workspace_path,
     a.remote_manager,a.remote_anchor,a.remote_anchor_generation)
    FROM project_assignments a WHERE projects.id=a.project;
UPDATE projects SET (transfer_intent,saved_context,launch_command) =
    (t.intent,t.saved_context,t.launch_command)
    FROM project_transfers t WHERE projects.id=t.project;
DROP TABLE project_transfers;
DROP TABLE project_assignments;

-- Local task controls carry the manager principal just like task.create.
UPDATE task_admissions AS a SET principal=m.principal FROM task_admissions m
    WHERE m.method='task.manager_attribution' AND m.id='task-manager-attribution/'||a.id;
UPDATE task_admissions AS a SET principal=json_extract(e.data,'$.actor') FROM events e
    WHERE e.kind='task.manager_mutation' AND a.id=json_extract(e.data,'$.request_id')
      AND a.created_at=e.ts AND a.method=json_extract(e.data,'$.method') AND a.principal='owner';
UPDATE writes SET principal=a.principal FROM task_admissions a
    WHERE writes.id=a.id AND a.principal GLOB 'agent:*' AND writes.principal='owner';
DELETE FROM task_admissions WHERE method='task.manager_attribution';

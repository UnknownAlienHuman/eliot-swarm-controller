-- Keep one row per recipient and the input link used by Desktop chat.
DROP TRIGGER mail_notice_revision_agents_insert;
DROP TRIGGER mail_notice_revision_agents_delete;
DROP TRIGGER mail_notice_revision_agents_update;
DROP TRIGGER mail_notice_revision_events_insert;
DROP TRIGGER mail_notice_revision_events_delete;
DROP TRIGGER mail_notice_revision_events_update;
DROP TRIGGER mail_notice_revision_commands_insert;
DROP TRIGGER mail_notice_revision_commands_delete;
DROP TRIGGER mail_notice_revision_commands_update;
DROP TABLE mail_notices;
DROP TABLE attention_wakes;
DROP INDEX mail_restart_events;

ALTER TABLE trigger_checkpoints ADD COLUMN disabled_at INTEGER NOT NULL DEFAULT 0;
UPDATE trigger_checkpoints SET disabled_at=coalesce((SELECT admitted_at FROM messages
    WHERE recipient=0 AND thread='trigger:'||trigger_id AND owner_wait_closed_at IS NULL),0)
WHERE disabled_reason IS NOT NULL;

ALTER TABLE owner_inbox_snoozes ADD COLUMN acknowledged INTEGER NOT NULL DEFAULT 0;
UPDATE writes SET result='"Acknowledged"' WHERE method='owner.decide' AND json_type(result,'$.Acknowledged')='object';
-- Only supervisor incidents without their own record need durable state.
CREATE TABLE supervisor_waits(subject TEXT PRIMARY KEY, wait TEXT NOT NULL, updated_at INTEGER NOT NULL) WITHOUT ROWID;
INSERT INTO supervisor_waits
SELECT thread,text,admitted_at FROM messages
 WHERE recipient=0 AND owner_wait_closed_at IS NULL
 AND (thread NOT GLOB 'task*:*' OR thread GLOB 'task-check-stall:*')
 AND thread NOT GLOB 'hold:*' AND thread NOT GLOB 'workspace-resume:*'
 AND thread NOT GLOB 'scratch:*' AND thread NOT GLOB 'trigger:*' AND thread NOT GLOB 'git:retention:*'
 AND NOT (thread GLOB 'runtime-adoption:agent:*' AND
   (json_extract(text,'$.reason') GLOB 'Runtime adoption refused.*'
    OR json_extract(text,'$.reason') GLOB '* retains capacity because *'));

DROP TABLE context_noted_paths;
DROP TABLE var_scope_revisions;
ALTER TABLE task_paths RENAME TO old_task_paths;
CREATE TABLE task_paths (
    repository TEXT NOT NULL, path TEXT NOT NULL, task_id TEXT NOT NULL REFERENCES tasks(id),
    PRIMARY KEY(repository,path,task_id)
) WITHOUT ROWID;
INSERT INTO task_paths SELECT repository,path,task_id FROM old_task_paths WHERE peer='';
DROP TABLE old_task_paths;

CREATE TABLE mail (
    id INTEGER PRIMARY KEY AUTOINCREMENT, delivery_id TEXT NOT NULL UNIQUE,
    sender TEXT NOT NULL, sender_generation INTEGER, sender_attempt TEXT, sender_rev INTEGER,
    recipient INTEGER NOT NULL, recipient_generation INTEGER NOT NULL,
    recipient_task TEXT, recipient_attempt TEXT, recipient_rev INTEGER,
    thread TEXT, reply_to_delivery TEXT, text TEXT NOT NULL,
    admitted_at INTEGER NOT NULL, read_at INTEGER, input_command TEXT
);
INSERT INTO mail
SELECT id,delivery_id,sender,sender_generation,sender_attempt,sender_rev,
       recipient,recipient_generation,recipient_task,recipient_attempt,recipient_rev,
       thread,reply_to_delivery,text,admitted_at,read_at,presentation_command
  FROM messages WHERE recipient<>0;
DROP TABLE messages;
ALTER TABLE mail RENAME TO messages;
DROP TABLE mail_notice_revision;
CREATE INDEX messages_inbox ON messages(recipient,read_at,id);
CREATE INDEX messages_task_inbox ON messages(recipient_task,recipient_attempt,recipient_rev,read_at,id) WHERE recipient=-1;
CREATE INDEX messages_thread ON messages(thread,id);
CREATE INDEX messages_input ON messages(input_command) WHERE input_command IS NOT NULL;
CREATE INDEX messages_prune_acked ON messages(read_at,delivery_id) WHERE read_at IS NOT NULL;
CREATE INDEX messages_prune_legacy_advisory_unread
                     ON messages(admitted_at, id)
                     WHERE read_at IS NULL
                       AND sender IN ('owner', 'swarm') AND thread GLOB 'attention-*-advisory'
     AND (text GLOB ('Eliot attention report for Agent a' || recipient || ' generation *. Incident *')
          OR text GLOB ('Eliot attention recovery for Agent a' || recipient || ' generation *. Incident *'))
     AND text GLOB '*See the structured x.user.agent.attention event for details.';

ALTER TABLE child_cleanup RENAME TO old_child_cleanup;
CREATE TABLE child_cleanup (
    child INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    child_generation INTEGER NOT NULL, parent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    parent_generation INTEGER NOT NULL, stop_id TEXT NOT NULL, not_before INTEGER NOT NULL,
    state TEXT NOT NULL, reason TEXT NOT NULL, detail TEXT, plan_id TEXT, apply_id TEXT,
    PRIMARY KEY(child,child_generation)
) WITHOUT ROWID;
INSERT INTO child_cleanup
SELECT child,child_generation,parent,parent_generation,stop_id,not_before,state,reason,detail,plan_id,apply_id
FROM old_child_cleanup;
DROP TABLE old_child_cleanup;
CREATE INDEX child_cleanup_due ON child_cleanup(not_before,child,child_generation) WHERE state='pending';

DROP INDEX pending_var_writes;
DELETE FROM writes WHERE method IN ('mail.send','mail.ack','hook.event','claim.set','claim.release','var.set','var.set.rejected','var.set.pending');

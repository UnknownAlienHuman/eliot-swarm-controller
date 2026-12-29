-- Store 238. Preserve creation order (including triggers) from 2acf2671.
-- The registration indexes and membership view use the host's path semantics.
CREATE TABLE schema_migrations (
                     version INTEGER PRIMARY KEY
                 , recovery_pending INTEGER NOT NULL DEFAULT 0);
CREATE TABLE agents (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 generation INTEGER NOT NULL DEFAULT 0,
                 name TEXT UNIQUE,
                 project TEXT NOT NULL,
                 harness TEXT NOT NULL,
                 profile TEXT NOT NULL,
                 workspace TEXT,
                 token TEXT UNIQUE,
                 state TEXT NOT NULL,
                 active_turn TEXT,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL
             , profile_snapshot TEXT NOT NULL DEFAULT '{{}}', native_scope TEXT, native_ref TEXT, effective TEXT, pending TEXT NOT NULL DEFAULT '[]', origin TEXT NOT NULL DEFAULT 'eliot' CHECK(origin IN ('eliot','native','external')), observe_only INTEGER NOT NULL DEFAULT 0
                     CHECK(observe_only IN (0,1) AND (state <> 'unknown' OR observe_only = 1) AND (observe_only = 0 OR token IS NULL)), capacity_generation INTEGER
                     CHECK(capacity_generation IS NULL OR capacity_generation > 0), parent INTEGER REFERENCES agents(id), root INTEGER REFERENCES agents(id), depth INTEGER NOT NULL DEFAULT 0
                     CHECK(depth >= 0), control TEXT NOT NULL DEFAULT 'self'
                     CHECK(control IN ('self', 'tree', 'project')), native_child_revision INTEGER NOT NULL DEFAULT 0
                     CHECK(typeof(native_child_revision) = 'integer' AND native_child_revision >= 0), profile_inherited INTEGER NOT NULL DEFAULT 0
                     CHECK(profile_inherited IN (0, 1)), profile_choice TEXT, archived INTEGER NOT NULL DEFAULT 0 CHECK(archived IN (0,1)), chat INTEGER NOT NULL DEFAULT 0 CHECK(chat IN (0,1)), custody_namespace TEXT, project_scope TEXT, instruction_delivery TEXT, policy_applied INTEGER NOT NULL DEFAULT 0
                     CHECK(policy_applied IN (0,1)), policy_opt_out_reason TEXT, owner_rules_delivery TEXT, native_wake_interrupted_generation INTEGER, first_owner_command TEXT
                    REFERENCES commands(id) ON DELETE SET NULL, routing_account TEXT, command_stop_seq INTEGER NOT NULL DEFAULT 0);
CREATE INDEX agents_state ON agents(state);
CREATE INDEX agents_recent ON agents(updated_at DESC, id DESC);
CREATE TABLE events (
                 seq INTEGER PRIMARY KEY AUTOINCREMENT,
                 ts INTEGER NOT NULL,
                 kind TEXT NOT NULL,
                 family TEXT,
                 agent INTEGER,
                 generation INTEGER,
                 source TEXT NOT NULL,
                 native_id TEXT,
                 cursor TEXT,
                 payload_digest BLOB,
                 data TEXT NOT NULL, subject TEXT, cause TEXT, task_id TEXT, task_rev INTEGER, task_gen INTEGER, attempt_id TEXT, runtime_id TEXT, current INTEGER NOT NULL DEFAULT 1
                     CHECK (current IN (0,1)),
                 CHECK(payload_digest IS NULL OR length(payload_digest) = 32)
             );
CREATE INDEX events_agent ON events(agent, seq);
CREATE INDEX events_kind ON events(kind, seq);
CREATE UNIQUE INDEX events_native
                 ON events(agent, generation, source, native_id)
                 WHERE native_id IS NOT NULL;
CREATE TABLE commands (
                 id TEXT PRIMARY KEY,
                 principal TEXT NOT NULL,
                 method TEXT NOT NULL,
                 payload_digest BLOB NOT NULL,
                 target INTEGER REFERENCES agents(id),
                 expected_generation INTEGER,
                 generation INTEGER,
                 expected_turn_id TEXT,
                 parent_command TEXT REFERENCES commands(id),
                 link_kind TEXT,
                 ordinal INTEGER,
                 turn_id TEXT,
                 verb TEXT NOT NULL,
                 args TEXT NOT NULL,
                 state TEXT NOT NULL,
                 outcome TEXT,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL, request_id TEXT, probe INTEGER NOT NULL DEFAULT 0
                     CHECK(probe IN (0,1)), cause TEXT, project_binding TEXT, selector TEXT, config_revision INTEGER NOT NULL DEFAULT 0
                     CHECK(typeof(config_revision) = 'integer' AND config_revision >= 0), assignment_busy INTEGER NOT NULL DEFAULT 0
                     CHECK(assignment_busy IN (0,1)), assignment_binding TEXT, assignment_usage TEXT, children_pruned INTEGER NOT NULL DEFAULT 0, interrupt_ack TEXT,
                 CHECK((parent_command IS NULL AND link_kind IS NULL AND ordinal IS NULL)
                    OR (parent_command IS NOT NULL AND link_kind IS NOT NULL
                        AND ordinal IS NOT NULL AND ordinal >= 0))
             );
CREATE INDEX commands_target ON commands(target, created_at);
CREATE UNIQUE INDEX commands_children
                 ON commands(parent_command, ordinal)
                 WHERE parent_command IS NOT NULL;
CREATE TABLE turns (
                 agent INTEGER NOT NULL REFERENCES agents(id),
                 generation INTEGER NOT NULL,
                 turn_id TEXT NOT NULL,
                 state TEXT NOT NULL,
                 status TEXT,
                 final_text TEXT,
                 started_at INTEGER,
                 completed_at INTEGER, usage TEXT, outcome TEXT
                     CHECK(outcome IS NULL OR outcome IN ('success','failure','interrupted','unknown')), native_status TEXT
                     CHECK(native_status IS NULL OR length(native_status) > 0), config_revision INTEGER NOT NULL DEFAULT 0
                     CHECK(typeof(config_revision) = 'integer' AND config_revision >= 0), preceded_by TEXT, resolution_source TEXT
                   CHECK(resolution_source IS NULL OR resolution_source IN ('owner', 'unknown')), effective_model TEXT, native_error_message TEXT, tool_calls INTEGER NOT NULL DEFAULT 0 CHECK(tool_calls >= 0), messages INTEGER NOT NULL DEFAULT 0 CHECK(messages >= 0), start_command_id TEXT, insertion_seq INTEGER NOT NULL DEFAULT 0, native_trigger TEXT, native_followup_pending INTEGER NOT NULL DEFAULT 0
                 CHECK (native_followup_pending IN (0, 1)), native_wake_cancel_reason TEXT, assignment_usage TEXT, native_interrupted INTEGER NOT NULL DEFAULT 0,
                 PRIMARY KEY(agent, generation, turn_id)
             );
CREATE TABLE source_owners (
                 agent INTEGER NOT NULL REFERENCES agents(id),
                 generation INTEGER NOT NULL,
                 family TEXT NOT NULL,
                 source TEXT NOT NULL,
                 mechanism TEXT NOT NULL,
                 PRIMARY KEY(agent, generation, family)
             );
CREATE TABLE source_state (
                 agent INTEGER NOT NULL REFERENCES agents(id),
                 generation INTEGER NOT NULL,
                 source TEXT NOT NULL,
                 cursor TEXT,
                 last_store_seq INTEGER,
                 last_batch_id TEXT,
                 last_batch_digest BLOB,
                 last_batch_first_seq INTEGER,
                 last_batch_last_seq INTEGER,
                 state TEXT NOT NULL CHECK(state IN ('open', 'closed')),
                 health TEXT NOT NULL CHECK(health IN ('ok', 'slow', 'stale', 'error')),
                 updated_at INTEGER NOT NULL, gap_id TEXT, gap_digest BLOB
                     CHECK(gap_digest IS NULL OR length(gap_digest) = 32), gap_from TEXT, gap_to TEXT, gap_seq INTEGER, last_handoff_digest BLOB
                     CHECK(last_handoff_digest IS NULL OR length(last_handoff_digest) = 32), last_handoff TEXT
                     CHECK((last_handoff IS NULL) = (last_handoff_digest IS NULL)), last_batch_dropped INTEGER NOT NULL DEFAULT 0
                     CHECK (last_batch_dropped >= 0), last_batch_replay TEXT,
                 PRIMARY KEY(agent, generation, source),
                 CHECK(last_batch_digest IS NULL OR length(last_batch_digest) = 32)
             );
CREATE TABLE writes (
                 id TEXT PRIMARY KEY,
                 principal TEXT NOT NULL,
                 method TEXT NOT NULL,
                 payload_digest BLOB NOT NULL,
                 result TEXT NOT NULL,
                 created_at INTEGER NOT NULL
             , inference_seq INTEGER CHECK(inference_seq>0), effect_id TEXT, settled_at INTEGER);
CREATE UNIQUE INDEX agents_native
                     ON agents(native_scope, native_ref)
                     WHERE native_scope IS NOT NULL AND native_ref IS NOT NULL;
CREATE INDEX commands_request_open
                     ON commands(target, generation, request_id, state)
                     WHERE request_id IS NOT NULL;
CREATE TABLE pending_requests (
                     agent INTEGER NOT NULL REFERENCES agents(id),
                     generation INTEGER NOT NULL,
                     request_id TEXT NOT NULL,
                     turn_id TEXT NOT NULL,
                     kind TEXT NOT NULL,
                     details TEXT NOT NULL,
                     state TEXT NOT NULL CHECK(state IN ('pending', 'resolved', 'stale')),
                     PRIMARY KEY(agent, generation, request_id)
                 );
CREATE INDEX pending_requests_open
                     ON pending_requests(agent, generation, turn_id, request_id)
                     WHERE state = 'pending';
CREATE TABLE processes (
                     host_boot_id TEXT NOT NULL CHECK(length(host_boot_id) > 0),
                     pid INTEGER NOT NULL CHECK(pid > 0 AND pid <= 4294967295),
                     start_time INTEGER NOT NULL CHECK(start_time >= 0),
                     owner TEXT NOT NULL,
                     role TEXT NOT NULL,
                     state TEXT NOT NULL CHECK(state IN ('running', 'exited', 'unknown')),
                     exit_code INTEGER,
                     updated_at INTEGER NOT NULL, observed_as_child INTEGER
                     NOT NULL DEFAULT 0 CHECK (observed_as_child IN (0, 1)),
                     PRIMARY KEY(host_boot_id, pid, start_time),
                     CHECK(exit_code IS NULL OR state = 'exited')
                 );
CREATE INDEX processes_owner ON processes(owner, state);
CREATE TABLE agent_edits (
                     agent INTEGER NOT NULL,
                     generation INTEGER NOT NULL,
                     workspace TEXT NOT NULL,
                     path TEXT NOT NULL,
                     updated_at INTEGER NOT NULL,
                     PRIMARY KEY(agent, generation, path)
                 );
CREATE INDEX agent_edits_workspace ON agent_edits(workspace, path);
CREATE TABLE git_workspaces (
                     workspace TEXT PRIMARY KEY,
                     head TEXT,
                     updated_at INTEGER NOT NULL
                 );
CREATE INDEX agents_capacity_reserved ON agents(capacity_generation)
                     WHERE capacity_generation IS NOT NULL;
CREATE TABLE project_registrations (
                     revision INTEGER PRIMARY KEY AUTOINCREMENT,
                     id TEXT NOT NULL UNIQUE,
                     checkout TEXT NOT NULL,
                     repo_common_dir TEXT NOT NULL,
                     profiles TEXT NOT NULL,
                     actions TEXT NOT NULL
                 , interpreters TEXT NOT NULL DEFAULT '{{}}', run_env TEXT NOT NULL DEFAULT '[]', git TEXT, publication_since INTEGER
                 CHECK (publication_since BETWEEN 1 AND revision));
CREATE TABLE rule_history_coverage (
                     singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                     pruned_through INTEGER NOT NULL CHECK(pruned_through >= 0)
                 );
CREATE INDEX commands_git_fetch_open_repo ON commands(
                     json_extract(args, '$.common_dir')
                 ) WHERE verb = 'git.fetch'
                     AND state IN ('accepted','queued','dispatched','unknown');
CREATE TABLE store_identity (
             singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
             id TEXT NOT NULL,
             since_seq INTEGER NOT NULL
         );
CREATE INDEX commands_unsettled_created ON commands(created_at)
                     WHERE state IN ('accepted', 'queued', 'dispatched', 'unknown');
CREATE INDEX processes_owner_identity
                     ON processes(owner, host_boot_id, pid, start_time);
CREATE TABLE goals (
                     agent INTEGER NOT NULL,
                     mode TEXT NOT NULL,
                     generation INTEGER NOT NULL,
                     revision INTEGER NOT NULL,
                     definition TEXT NOT NULL,
                     state TEXT NOT NULL,
                     last_round_key TEXT,
                     updated_at INTEGER NOT NULL,
                     PRIMARY KEY(agent, mode)
                 );
CREATE TABLE goal_markers (
                     agent INTEGER NOT NULL,
                     mode TEXT NOT NULL,
                     generation INTEGER NOT NULL,
                     revision INTEGER NOT NULL,
                     round_key INTEGER NOT NULL,
                     holder TEXT NOT NULL,
                     state TEXT NOT NULL CHECK(state IN ('running', 'unknown')),
                     updated_at INTEGER NOT NULL, round_key_kind TEXT NOT NULL DEFAULT 'idle'
                     CHECK(round_key_kind IN ('idle', 'slot')), custody_closed INTEGER NOT NULL DEFAULT 0
                     CHECK (custody_closed IN (0, 1)),
                     PRIMARY KEY(agent, mode, generation, revision, round_key)
                 );
CREATE TABLE messages (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     delivery_id TEXT NOT NULL UNIQUE,
                     sender TEXT NOT NULL, sender_generation INTEGER,
                     recipient INTEGER NOT NULL, recipient_generation INTEGER NOT NULL,
                     thread TEXT, reply_to_delivery TEXT,
                     mode TEXT NOT NULL, text TEXT NOT NULL, content_digest BLOB NOT NULL,
                     admitted_at INTEGER NOT NULL, presented_at INTEGER,
                     presentation_command TEXT, read_at INTEGER
                 , wake INTEGER NOT NULL DEFAULT 1 CHECK (wake IN (0, 1)), inline_ack_pending INTEGER NOT NULL DEFAULT 0
                     CHECK (inline_ack_pending IN (0, 1)), inline_wake_retries INTEGER NOT NULL DEFAULT 0
                     CHECK (inline_wake_retries BETWEEN 0 AND 2), owner_wait_closed_at INTEGER, panic_evidence_json TEXT
                     CHECK(panic_evidence_json IS NULL OR json_valid(panic_evidence_json)), sender_attempt TEXT, sender_rev INTEGER, recipient_task TEXT, recipient_attempt TEXT, recipient_rev INTEGER
                   CHECK (recipient <> -1 OR (wake=0 AND recipient_task IS NOT NULL
                     AND recipient_attempt IS NOT NULL AND recipient_rev IS NOT NULL
                     AND sender_attempt IS NOT NULL AND sender_rev IS NOT NULL)));
CREATE INDEX messages_inbox ON messages(recipient,read_at,id);
CREATE INDEX messages_thread ON messages(thread,id);
CREATE TABLE vars (
                     scope TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
                     version INTEGER NOT NULL, set_by TEXT NOT NULL, note TEXT,
                     set_at INTEGER NOT NULL,
                     PRIMARY KEY(scope,key)
                 );
CREATE TABLE mail_notices (
                     recipient INTEGER PRIMARY KEY REFERENCES agents(id),
                     last_notice_at INTEGER NOT NULL,
                     open_notice_command TEXT
                 );
CREATE INDEX messages_prune_acked ON messages(read_at, delivery_id)
                     WHERE read_at IS NOT NULL;
CREATE INDEX agents_parent ON agents(parent);
CREATE INDEX agents_root ON agents(root);
CREATE TABLE claims (
                     agent INTEGER NOT NULL, generation INTEGER NOT NULL, glob TEXT NOT NULL,
                     note TEXT, expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL,
                     PRIMARY KEY(agent,generation,glob)
                 );
CREATE INDEX claims_expiry ON claims(expires_at);
CREATE TABLE owned_exits (
                     agent INTEGER NOT NULL, generation INTEGER NOT NULL,
                     proven_at INTEGER NOT NULL,
                     PRIMARY KEY(agent, generation)
                 );
CREATE TABLE native_child_registrations (
                     producer INTEGER NOT NULL REFERENCES agents(id),
                     producer_generation INTEGER NOT NULL CHECK(producer_generation > 0),
                     parent INTEGER NOT NULL REFERENCES agents(id),
                     parent_generation INTEGER NOT NULL CHECK(parent_generation > 0),
                     registration_id TEXT NOT NULL,
                     child INTEGER NOT NULL UNIQUE REFERENCES agents(id),
                     request TEXT NOT NULL, ack TEXT NOT NULL, parent_turn_id TEXT,
                     PRIMARY KEY(parent, parent_generation, registration_id)
                 );
CREATE INDEX commands_context_pending ON commands(
                     target, generation, json_extract(args, '$.point'), turn_id, created_at
                 ) WHERE verb = 'inject' AND state IN ('accepted', 'queued');
CREATE INDEX native_children_producer ON native_child_registrations(producer, producer_generation, child);
CREATE INDEX turns_native_activity ON turns(agent, generation, state, COALESCE(completed_at, started_at, 0));
CREATE INDEX events_native_progress_time ON events(agent, generation, ts DESC)
                     WHERE native_id IS NOT NULL AND source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                     AND kind IN ('turn.started', 'turn.completed', 'message.completed',
                                  'tool.started', 'tool.completed', 'request.opened', 'request.resolved', 'request.closed');
CREATE INDEX events_git_progress_time ON events(agent, generation, ts DESC)
                     WHERE source = 'git' AND kind = 'file.changed';
CREATE TRIGGER native_child_activity_revision AFTER INSERT ON events
                 WHEN NEW.agent IS NOT NULL AND NEW.generation IS NOT NULL AND (
                     NEW.kind IN ('agent.created', 'turn.started', 'turn.completed', 'turn.unknown', 'turn.resolved',
                                  'message.completed', 'tool.started', 'tool.completed',
                                  'request.opened', 'request.resolved', 'request.closed', 'agent.lost')
                     OR NEW.kind GLOB 'session.*'
                     OR (NEW.kind GLOB 'source.*'
                         AND COALESCE(json_extract(NEW.data, '$.source'), '') NOT IN ('daemon', 'os', 'git', 'workspace_process')))
                 BEGIN
                     UPDATE agents SET native_child_revision = native_child_revision + 1
                     WHERE id = (SELECT producer FROM native_child_registrations WHERE child = NEW.agent)
                       AND generation = (SELECT producer_generation FROM native_child_registrations WHERE child = NEW.agent)
                       AND EXISTS(SELECT 1 FROM agents c WHERE c.id = NEW.agent AND c.generation = NEW.generation);
                     UPDATE agents SET native_child_revision = native_child_revision + 1
                     WHERE id = NEW.agent AND generation = NEW.generation
                       AND (NEW.kind GLOB 'source.*' OR NEW.kind GLOB 'session.*' OR NEW.kind = 'agent.lost')
                       AND EXISTS(SELECT 1 FROM native_child_registrations r
                           WHERE r.producer = NEW.agent AND r.producer_generation = NEW.generation);
                 END;
CREATE TRIGGER native_child_progress_pruned AFTER DELETE ON events
                 WHEN OLD.native_id IS NOT NULL AND OLD.source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                     AND OLD.kind IN ('turn.started', 'turn.completed', 'message.completed',
                                      'tool.started', 'tool.completed', 'request.opened', 'request.resolved', 'request.closed')
                 BEGIN
                     UPDATE agents SET native_child_revision = native_child_revision + 1
                     WHERE id = (SELECT producer FROM native_child_registrations WHERE child = OLD.agent)
                       AND generation = (SELECT producer_generation FROM native_child_registrations WHERE child = OLD.agent)
                       AND EXISTS(SELECT 1 FROM agents c WHERE c.id = OLD.agent AND c.generation = OLD.generation);
                 END;
CREATE INDEX agents_list_state ON agents(state, id);
CREATE INDEX agents_list_project ON agents(project, id);
CREATE INDEX agents_list_harness ON agents(harness, id);
CREATE INDEX agents_list_parent ON agents(parent, id);
CREATE INDEX agents_list_root ON agents(root, id);
CREATE TABLE attention_wakes (
                     recipient INTEGER NOT NULL REFERENCES agents(id),
                     thread TEXT NOT NULL,
                     woken_at INTEGER NOT NULL,
                     PRIMARY KEY(recipient, thread)
                 );
CREATE INDEX attention_wakes_thread ON attention_wakes(thread);
CREATE TABLE session_usage (
                     agent INTEGER NOT NULL REFERENCES agents(id),
                     generation INTEGER NOT NULL CHECK(generation > 0),
                     snapshot TEXT NOT NULL,
                     observed_at INTEGER NOT NULL CHECK(observed_at >= 0), native_scope TEXT, native_ref TEXT
                       CHECK ((native_scope IS NULL) = (native_ref IS NULL)),
                     PRIMARY KEY(agent, generation)
                 );
CREATE TABLE inference_clients (
                     client_id TEXT PRIMARY KEY, current_version INTEGER NOT NULL,
                     current_hash TEXT NOT NULL, current_file TEXT NOT NULL, pending_version INTEGER, pending_hash TEXT, pending_file TEXT,
                     previous_version INTEGER, previous_hash TEXT,
                     rotation_seq INTEGER NOT NULL DEFAULT 0, pending_proven INTEGER NOT NULL DEFAULT 0,
                     last_admission_seq INTEGER NOT NULL DEFAULT 0, last_write_seq INTEGER NOT NULL DEFAULT 0 CHECK(last_write_seq>=0), retain_after_seq INTEGER NOT NULL DEFAULT 0 CHECK(retain_after_seq>=0), write_retain_after_seq INTEGER NOT NULL DEFAULT 0 CHECK(write_retain_after_seq>=0), previous_file TEXT, previous_retirement_id TEXT, previous_retirement_complete INTEGER NOT NULL DEFAULT 0, previous_read_call_id TEXT, previous_release_proven INTEGER NOT NULL DEFAULT 0, previous_restarted INTEGER NOT NULL DEFAULT 0, expired_id_through_ms INTEGER NOT NULL DEFAULT -1 CHECK(expired_id_through_ms>=-1));
CREATE TABLE inference_calls (
                     id TEXT PRIMARY KEY REFERENCES writes(id), client_id TEXT NOT NULL REFERENCES inference_clients(client_id),
                     admission_seq INTEGER NOT NULL, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                     request TEXT NOT NULL, route TEXT NOT NULL, result_sha256 TEXT, result_bytes INTEGER,
                     cleanup_complete INTEGER NOT NULL DEFAULT 0, native_session_id TEXT, native_turns INTEGER,
                     cancel_id TEXT REFERENCES writes(id), release_id TEXT REFERENCES writes(id),
                     UNIQUE(client_id, admission_seq));
CREATE INDEX inference_client_calls ON inference_calls(client_id, admission_seq);
CREATE UNIQUE INDEX inference_write_inventory ON writes(principal,inference_seq) WHERE inference_seq IS NOT NULL;
CREATE TABLE settings_history (
                     revision INTEGER PRIMARY KEY AUTOINCREMENT,
                     previous_revision TEXT,
                     current_revision TEXT NOT NULL,
                     changed_sections TEXT NOT NULL,
                     author TEXT NOT NULL,
                     status TEXT NOT NULL CHECK(status IN ('pending','applied','not_applied','unknown')),
                     created_at INTEGER NOT NULL
                 );
CREATE INDEX settings_history_created
                     ON settings_history(created_at DESC, revision DESC);
CREATE VIEW assignment_busy_membership AS
                   SELECT l.id AS launch_id FROM commands l
                   WHERE l.verb='launch'
                     AND json_extract(l.args,'$.assignment.key') IS NOT NULL
                     AND (l.state IN ('accepted','queued','dispatched','unknown')
                       OR EXISTS (
                         SELECT 1 FROM commands s WHERE s.parent_command=l.id
                           AND s.link_kind='send' AND (
                             s.state IN ('accepted','queued','dispatched','unknown')
                             OR (s.state='applied' AND (s.turn_id IS NULL OR EXISTS (
                               SELECT 1 FROM turns t WHERE t.agent=s.target
                                 AND t.generation=s.generation AND t.turn_id=s.turn_id
                                 AND t.state IN ('starting','running','unknown'))))
                           )
                       ));
CREATE INDEX commands_assignment_busy
                     ON commands(json_extract(args,'$.assignment.key'))
                     WHERE verb='launch' AND assignment_busy=1;
CREATE INDEX commands_assignment_turn
                     ON commands(target,generation,turn_id,parent_command)
                     WHERE link_kind='send' AND state='applied' AND turn_id IS NOT NULL;
CREATE TRIGGER assignment_commands_insert
                 AFTER INSERT ON commands BEGIN
                   UPDATE commands SET assignment_busy = EXISTS (
                     SELECT 1 FROM assignment_busy_membership m
                     WHERE m.launch_id=commands.id)
                   WHERE id IN (NEW.id, NEW.parent_command) AND verb='launch';
                 END;
CREATE TRIGGER assignment_commands_update
                 AFTER UPDATE OF verb,args,state,parent_command,link_kind,target,generation,turn_id
                 ON commands BEGIN
                   UPDATE commands SET assignment_busy = EXISTS (
                     SELECT 1 FROM assignment_busy_membership m
                     WHERE m.launch_id=commands.id)
                   WHERE id IN (NEW.id, NEW.parent_command, OLD.parent_command)
                     AND verb='launch';
                 END;
CREATE TRIGGER assignment_commands_delete
                 AFTER DELETE ON commands BEGIN
                   UPDATE commands SET assignment_busy = EXISTS (
                     SELECT 1 FROM assignment_busy_membership m
                     WHERE m.launch_id=commands.id)
                   WHERE id=OLD.parent_command AND verb='launch';
                 END;
CREATE TRIGGER assignment_turns_insert
                 AFTER INSERT ON turns BEGIN
                   UPDATE commands SET assignment_busy = EXISTS (
                     SELECT 1 FROM assignment_busy_membership m
                     WHERE m.launch_id=commands.id)
                   WHERE id IN (
                     SELECT s.parent_command FROM commands s INDEXED BY commands_assignment_turn
                     WHERE s.link_kind='send' AND s.state='applied' AND s.turn_id IS NOT NULL
                       AND s.target=NEW.agent AND s.generation=NEW.generation
                       AND s.turn_id=NEW.turn_id AND s.parent_command IS NOT NULL
                   ) AND verb='launch';
                 END;
CREATE TRIGGER assignment_turns_update
                 AFTER UPDATE OF agent,generation,turn_id,state ON turns BEGIN
                   UPDATE commands SET assignment_busy = EXISTS (
                     SELECT 1 FROM assignment_busy_membership m
                     WHERE m.launch_id=commands.id)
                   WHERE id IN (
                     SELECT s.parent_command FROM commands s INDEXED BY commands_assignment_turn
                     WHERE s.link_kind='send' AND s.state='applied' AND s.turn_id IS NOT NULL
                       AND s.target=OLD.agent AND s.generation=OLD.generation
                       AND s.turn_id=OLD.turn_id AND s.parent_command IS NOT NULL
                     UNION
                     SELECT s.parent_command FROM commands s INDEXED BY commands_assignment_turn
                     WHERE s.link_kind='send' AND s.state='applied' AND s.turn_id IS NOT NULL
                       AND s.target=NEW.agent AND s.generation=NEW.generation
                       AND s.turn_id=NEW.turn_id AND s.parent_command IS NOT NULL
                   ) AND verb='launch';
                 END;
CREATE TRIGGER assignment_turns_delete
                 AFTER DELETE ON turns BEGIN
                   UPDATE commands SET assignment_busy = EXISTS (
                     SELECT 1 FROM assignment_busy_membership m
                     WHERE m.launch_id=commands.id)
                   WHERE id IN (
                     SELECT s.parent_command FROM commands s INDEXED BY commands_assignment_turn
                     WHERE s.link_kind='send' AND s.state='applied' AND s.turn_id IS NOT NULL
                       AND s.target=OLD.agent AND s.generation=OLD.generation
                       AND s.turn_id=OLD.turn_id AND s.parent_command IS NOT NULL
                   ) AND verb='launch';
                 END;
CREATE INDEX commands_turn_unknown
                    ON commands(target, generation, turn_id, state, id)
                    WHERE state IN ('accepted','queued','dispatched','unknown');
CREATE TABLE cleanup_plans (id TEXT PRIMARY KEY, principal TEXT NOT NULL, body TEXT NOT NULL, apply_id TEXT UNIQUE, assignment_binding TEXT);
CREATE INDEX writes_principal_method ON writes(principal, method);
CREATE INDEX agents_list_archived ON agents(archived,id);
CREATE INDEX events_heavy_agent_generation
                     ON events(agent, generation, seq) WHERE kind = 'activity.heavy';
CREATE INDEX processes_live_owner ON processes(owner)
                     WHERE state IN ('running','unknown');
CREATE INDEX events_git_hints ON events(agent, generation, seq)
                 WHERE kind = 'tool.completed' AND native_id IS NOT NULL
                   AND source NOT IN ('git', 'os', 'daemon')
                   AND json_extract(data, '$.tool') = 'fileChange'
                   AND json_extract(data, '$.status') = 'completed'
                   AND (CASE WHEN json_type(data, '$.changed_paths') = 'array'
                             THEN json_array_length(data, '$.changed_paths') > 0 ELSE 0 END
                        OR json_type(data, '$.changed_paths_truncated') = 'true'
                        OR json_type(data, '$.redacted') = 'true');
CREATE TABLE custody_binding (
                     singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                     store_id TEXT NOT NULL, data_dir BLOB NOT NULL, namespace TEXT NOT NULL
                 );
CREATE INDEX agents_list_project_scope
                   ON agents(COALESCE(project_scope, project), id);
CREATE TABLE project_assignments (
                     project TEXT PRIMARY KEY,
                     manager INTEGER,
                     manager_generation INTEGER,
                     epoch INTEGER NOT NULL CHECK(epoch > 0),
                     revision INTEGER NOT NULL CHECK(revision > 0),
                     start_command TEXT, workspace_path TEXT, workspace_adopted INTEGER NOT NULL DEFAULT 0
                     CHECK(workspace_adopted IN (0, 1)), remote_manager TEXT, remote_anchor INTEGER REFERENCES agents(id), remote_anchor_generation INTEGER,
                     CHECK((manager IS NULL) = (manager_generation IS NULL))
                 );
CREATE INDEX commands_prune_roots ON commands(created_at, id)
                    WHERE parent_command IS NULL;
CREATE INDEX agents_list_archived_state
                    ON agents(archived, state, id);
CREATE TABLE project_transfers (
                     project TEXT PRIMARY KEY,
                     intent TEXT NOT NULL UNIQUE,
                     saved_context TEXT,
                     launch_command TEXT UNIQUE
                 );
CREATE TABLE launch_intents (
                     id TEXT PRIMARY KEY REFERENCES writes(id),
                     project TEXT NOT NULL,
                     request TEXT NOT NULL,
                     parent_generation INTEGER,
                     assignment_epoch INTEGER,
                     remote_context TEXT,
                     route TEXT
                 , owner_process TEXT, owner_automation INTEGER NOT NULL
                     DEFAULT 0 CHECK(owner_automation IN (0,1)));
CREATE INDEX launch_intents_project ON launch_intents(project, id);
CREATE TABLE chat_organization (
                     agent INTEGER PRIMARY KEY REFERENCES agents(id),
                     project_link TEXT,
                     tags TEXT NOT NULL DEFAULT '[]'
                 , revision INTEGER NOT NULL DEFAULT 1, continued_from TEXT, content_source TEXT);
CREATE INDEX chat_organization_link ON chat_organization(project_link);
CREATE TABLE git_work_state (
                     workspace TEXT PRIMARY KEY,
                     base_oid TEXT,
                     commits_ahead INTEGER,
                     files_changed INTEGER,
                     insertions INTEGER,
                     deletions INTEGER,
                     diff_digest TEXT,
                     dirty_digest TEXT,
                     work_available INTEGER NOT NULL DEFAULT 0 CHECK(work_available IN (0, 1)),
                     work_error TEXT,
                     last_write_at INTEGER,
                     last_commit_at INTEGER,
                     updated_at INTEGER NOT NULL
                 );
CREATE INDEX processes_exited_child_updated ON processes(updated_at)
                     WHERE state = 'exited' AND role = 'child';
CREATE INDEX source_state_open_gap_seq ON source_state(gap_seq)
                     WHERE state = 'open' AND gap_seq IS NOT NULL AND gap_from IS NOT NULL;
CREATE INDEX messages_presentation_command ON messages(presentation_command)
                     WHERE presentation_command IS NOT NULL;
CREATE INDEX mail_notices_open_notice_command ON mail_notices(open_notice_command)
                     WHERE open_notice_command IS NOT NULL;
CREATE INDEX writes_created_at ON writes(created_at, id);
CREATE TABLE git_committed_oids (
                     agent INTEGER NOT NULL,
                     generation INTEGER NOT NULL,
                     source TEXT NOT NULL DEFAULT 'git' CHECK(source = 'git'),
                     oid TEXT NOT NULL,
                     PRIMARY KEY(agent, generation, oid),
                     FOREIGN KEY(agent, generation, source)
                         REFERENCES source_state(agent, generation, source) ON DELETE CASCADE
                 ) WITHOUT ROWID;
CREATE TRIGGER git_committed_oids_source_closed
                 AFTER UPDATE OF state ON source_state
                 WHEN OLD.source = 'git' AND OLD.state = 'open' AND NEW.state = 'closed'
                 BEGIN
                     DELETE FROM git_committed_oids
                     WHERE agent = NEW.agent AND generation = NEW.generation;
                 END;
CREATE TRIGGER git_committed_oids_generation_replaced
                 AFTER UPDATE OF generation ON agents
                 WHEN OLD.generation != NEW.generation
                 BEGIN
                     DELETE FROM git_committed_oids
                     WHERE agent = OLD.id AND generation = OLD.generation;
                 END;
CREATE TABLE turn_insertion_sequence (
                     singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                     last_seq INTEGER NOT NULL CHECK(last_seq >= 0)
                 );
CREATE INDEX turns_agent_result_order
                     ON turns(agent, generation DESC, insertion_seq DESC);
CREATE TABLE agent_generation_reasons (
                     agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                     generation INTEGER NOT NULL CHECK(generation >= 0),
                     reason TEXT NOT NULL CHECK(reason IN (
                         'launch', 'restart_resume', 'owner_resume', 'agent_resume',
                         'switch', 'handoff', 'attach', 'detach', 'unknown'
                     )),
                     PRIMARY KEY(agent, generation)
                 );
CREATE TABLE restart_resume_intents (
                     command_id TEXT PRIMARY KEY REFERENCES commands(id) ON DELETE CASCADE
                 , continuation_brief INTEGER NOT NULL
                         DEFAULT 0 CHECK (continuation_brief IN (0, 1)));
CREATE INDEX events_monitoring_agent
                 ON events(agent, kind, seq)
                 WHERE kind IN ('session.growth', 'x.user.agent.attention_step');
CREATE INDEX events_attention_report
                 ON events(json_extract(data, '$.data.incident_id'), json_extract(data, '$.data.phase'), seq)
                 WHERE kind = 'x.user.agent.attention';
CREATE INDEX events_attention_step
                 ON events(json_extract(data, '$.incident_id'), json_extract(data, '$.step'), seq)
                 WHERE kind = 'x.user.agent.attention_step';
CREATE INDEX events_tool_turn
                 ON events(agent, generation, kind, json_extract(data, '$.turn_id'), seq)
                 WHERE kind = 'tool.started' OR kind = 'tool.completed';
CREATE TABLE turn_attention_steps (
                     agent INTEGER NOT NULL,
                     generation INTEGER NOT NULL,
                     turn_id TEXT NOT NULL,
                     incident_kind TEXT NOT NULL,
                     step TEXT NOT NULL,
                     event_seq INTEGER NOT NULL,
                     claimed_at INTEGER NOT NULL,
                     command_id TEXT,
                     after_question_seq INTEGER,
                     PRIMARY KEY(agent, generation, turn_id, incident_kind, step),
                     FOREIGN KEY(agent, generation, turn_id)
                         REFERENCES turns(agent, generation, turn_id) ON DELETE CASCADE
                 );
CREATE UNIQUE INDEX turn_attention_step_command
                     ON turn_attention_steps(command_id) WHERE command_id IS NOT NULL;
CREATE UNIQUE INDEX turn_attention_one_question
                     ON turn_attention_steps(agent, generation, turn_id) WHERE step = 'question';
CREATE TABLE assignment_admissions (
                     assignment_key TEXT NOT NULL,
                     brief TEXT NOT NULL, task_id TEXT REFERENCES tasks(id),
                     PRIMARY KEY (assignment_key, brief)
                 ) WITHOUT ROWID;
CREATE TABLE assignment_legacy_floors (
                     assignment_key TEXT PRIMARY KEY,
                     cursor TEXT NOT NULL
                 , task_cutover_at INTEGER) WITHOUT ROWID;
CREATE INDEX agents_project_policy_window ON agents(project, created_at, id)
                     WHERE origin = 'eliot';
CREATE INDEX autonomy_activity_events_window ON events(kind, ts, seq, agent)
    WHERE kind = 'turn.started' OR kind = 'goal.round'
       OR kind = 'project.check.finished' OR kind = 'mail.delivered';
CREATE INDEX autonomy_activity_mcp_window ON events(ts, seq) WHERE kind = 'tool.started' AND source = 'daemon' AND agent IS NOT NULL
         AND json_extract(data, '$.origin') = 'swarm_mcp'
         AND json_extract(data, '$.tool') = 'swarm';
CREATE INDEX autonomy_activity_inject_window ON events(ts, seq) WHERE kind = 'command.applied' AND source = 'daemon' AND (
             json_extract(data, '$.verb') = 'inject'
             OR json_extract(data, '$.outcome.application_point') IN ('next_input', 'turn_safe_point')
             OR json_extract(data, '$.outcome.context_outcome.application_point') = 'active_turn'
         );
CREATE INDEX autonomy_activity_commands_window ON commands(created_at, id) WHERE verb = 'steer';
CREATE INDEX autonomy_activity_launch ON commands(target, created_at, id) WHERE verb = 'launch';
CREATE INDEX autonomy_fleet_agents_created_range
    ON agents(created_at DESC, id DESC) WHERE origin = 'eliot';
CREATE INDEX autonomy_fleet_agent_created_event
    ON events(agent, generation, seq) WHERE kind = 'agent.created';
CREATE INDEX autonomy_fleet_current_unknown_commands
    ON commands(id) WHERE state = 'unknown';
CREATE INDEX autonomy_fleet_unknown_event_lookup
    ON events(CAST(json_extract(data, '$.command_id') AS TEXT), ts DESC, seq DESC)
    WHERE kind = 'command.unknown';
CREATE INDEX autonomy_child_creation ON agents(parent, created_at);
CREATE INDEX autonomy_fleet_agent_state_event
    ON events(agent, generation, kind, ts DESC, seq DESC)
    WHERE kind IN ('agent.failed', 'agent.lost');
CREATE INDEX autonomy_fleet_turn_window
    ON turns(COALESCE(completed_at, started_at, 0), agent, generation, turn_id);
CREATE INDEX commands_fact_note_settlements ON commands(updated_at)
                     WHERE verb = 'inject' AND principal GLOB 'swarm_note:*';
CREATE INDEX events_context_moves ON events(ts, seq) WHERE (kind = 'context.moved' OR (
    kind = 'command.accepted' AND json_extract(data, '$.outcome.delivery') = 'moved'
    AND json_type(data, '$.note_kind') = 'text'));
CREATE TABLE context_notes_cursor (id INTEGER PRIMARY KEY CHECK(id=1), seq INTEGER NOT NULL);
CREATE TABLE context_noted_paths (
                     agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                     generation INTEGER NOT NULL, kind TEXT NOT NULL, path_key TEXT NOT NULL,
                     turn_id TEXT NOT NULL, note_id TEXT NOT NULL,
                     PRIMARY KEY(agent, generation, kind, path_key)
                 ) WITHOUT ROWID;
CREATE INDEX context_noted_paths_turn ON context_noted_paths(agent,generation,turn_id,note_id);
CREATE TABLE git_integration_custody (
                     command_id TEXT PRIMARY KEY REFERENCES commands(id) ON DELETE CASCADE,
                     scratch_id TEXT NOT NULL UNIQUE,
                     data_root TEXT NOT NULL,
                     checkout TEXT NOT NULL,
                     common_dir TEXT NOT NULL,
                     boot_id TEXT NOT NULL,
                     armed INTEGER NOT NULL DEFAULT 0,
                     process_identity TEXT,
                     ref_pending INTEGER NOT NULL DEFAULT 0,
                     cleaned INTEGER NOT NULL DEFAULT 0
                 );
CREATE INDEX git_integration_cleanup
                     ON git_integration_custody(common_dir) WHERE cleaned = 0;
CREATE TABLE owner_inbox_snoozes (
                     kind TEXT NOT NULL,
                     subject TEXT NOT NULL,
                     revision TEXT NOT NULL,
                     PRIMARY KEY (kind, subject)
                 ) WITHOUT ROWID;
CREATE INDEX owner_inbox_unknown_starts ON commands(target, created_at DESC, id DESC)
                     WHERE verb IN ('launch','resume') AND state = 'unknown';
CREATE INDEX owner_inbox_request_events
                     ON events(agent,generation,json_extract(data,'$.request_id'),kind,seq)
                     WHERE kind IN ('request.opened','request.resolved','request.closed');
CREATE INDEX owner_inbox_turn_events
                     ON events(agent,generation,CAST(json_extract(data,'$.turn_id') AS TEXT),seq)
                     WHERE json_type(data,'$.turn_id')='text';
CREATE INDEX owner_inbox_hold_events
                     ON events(CAST(json_extract(data,'$.scope') AS TEXT),seq)
                     WHERE kind IN ('provider.hold_updated','provider.hold_probe_started',
                                    'provider.hold_probe_outcome_unknown','provider.hold_cleared','provider.hold_probe_deferred');
CREATE INDEX owner_inbox_active_goals ON goals(agent,mode)
                     WHERE json_extract(state,'$.status') IN ('active','blocked');
CREATE INDEX owner_inbox_unknown_turns ON turns(agent,generation,turn_id)
                     WHERE state='unknown';
CREATE TABLE goal_check_history (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     project_id TEXT NOT NULL,
                     check_digest TEXT NOT NULL CHECK(length(check_digest) = 64),
                     duration_ms INTEGER NOT NULL CHECK(duration_ms >= 0)
                 );
CREATE INDEX goal_check_history_identity
                     ON goal_check_history(project_id, check_digest, id DESC);
CREATE INDEX attention_history_events
                     ON events(agent, generation, kind, seq)
                     WHERE kind = 'source.gap' OR kind = 'x.user.agent.attention'
                        OR kind = 'command.dispatched';
CREATE TABLE background_process_wakes (
                     id TEXT PRIMARY KEY,
                     agent INTEGER NOT NULL REFERENCES agents(id),
                     generation INTEGER NOT NULL,
                     turn_id TEXT NOT NULL,
                     host_boot_id TEXT NOT NULL,
                     pid INTEGER NOT NULL CHECK (pid > 0),
                     start_time INTEGER NOT NULL CHECK (start_time > 0),
                     command_line TEXT NOT NULL,
                     command_truncated INTEGER NOT NULL DEFAULT 0 CHECK (command_truncated IN (0, 1)),
                     state TEXT NOT NULL CHECK (state IN (
                         'waiting', 'delivering', 'delivery_pending',
                         'delivered', 'expired', 'stale', 'cancelled', 'failed', 'unknown'
                     )),
                     outcome_kind TEXT CHECK (outcome_kind IS NULL OR outcome_kind IN ('exited', 'expired')),
                     exit_code INTEGER,
                     output_tail TEXT,
                     note_text TEXT,
                     delivery_command_id TEXT NOT NULL UNIQUE,
                     delivery_verb TEXT CHECK (delivery_verb IS NULL OR delivery_verb IN ('send', 'inject')),
                     delivery_attempts INTEGER NOT NULL DEFAULT 0 CHECK (delivery_attempts >= 0),
                     delivery_next_at INTEGER NOT NULL DEFAULT 0 CHECK (delivery_next_at >= 0),
                     created_at INTEGER NOT NULL,
                     expires_at INTEGER NOT NULL,
                     settled_at INTEGER, tool_time_basis TEXT
                     CHECK (tool_time_basis IS NULL OR tool_time_basis IN ('native', 'commit')),
                     CHECK (expires_at >= created_at),
                     FOREIGN KEY (agent, generation, turn_id)
                         REFERENCES turns(agent, generation, turn_id)
                 );
CREATE INDEX background_process_wakes_open
                     ON background_process_wakes(state, created_at, id);
CREATE UNIQUE INDEX background_process_wakes_one_open_per_generation
                     ON background_process_wakes(agent, generation)
                     WHERE state IN ('waiting', 'delivering', 'delivery_pending');
CREATE INDEX background_process_wakes_autonomy_window
                     ON background_process_wakes(settled_at, id)
                     WHERE state IN ('delivered', 'expired', 'cancelled', 'failed', 'stale');
CREATE INDEX events_turn_notice
                     ON events(agent, generation, json_extract(data, '$.turn_id'), seq DESC)
                     WHERE kind = 'turn.notice';
CREATE INDEX events_turn_lifecycle
                     ON events(agent, generation, seq DESC)
                     WHERE kind IN ('turn.started', 'turn.completed', 'turn.unknown');
CREATE INDEX events_agent_lost
                     ON events(agent, generation, seq DESC)
                     WHERE kind = 'agent.lost';
CREATE INDEX agents_attention_active
                     ON agents(id)
                     WHERE observe_only = 0 AND state IN ('busy', 'waiting');
CREATE INDEX agents_lost_recent
                     ON agents(updated_at DESC, id DESC)
                     WHERE observe_only = 0 AND state = 'lost';
CREATE INDEX commands_target_active_start
                     ON commands(target, generation, expected_generation)
                     WHERE verb IN ('launch', 'resume')
                       AND state IN ('accepted', 'queued', 'dispatched');
CREATE INDEX commands_turn_steer_pending
                     ON commands(target, generation, turn_id, created_at)
                     WHERE verb = 'steer' AND state IN ('accepted', 'queued');
CREATE INDEX commands_owner_control_results
                     ON commands(target, generation, created_at DESC)
                     WHERE principal = 'owner'
                       AND (parent_command IS NULL OR link_kind = 'selector')
                       AND verb IN ('stop', 'interrupt')
                       AND state IN ('applied', 'rejected', 'failed', 'unknown');
CREATE TABLE native_session_unclassified (
                     harness TEXT NOT NULL,
                     native_scope TEXT NOT NULL,
                     native_ref TEXT NOT NULL,
                     admitted INTEGER NOT NULL CHECK (admitted >= 0),
                     dropped INTEGER NOT NULL CHECK (dropped >= 0),
                     PRIMARY KEY (harness, native_scope, native_ref)
                 ) WITHOUT ROWID;
CREATE INDEX native_child_parent_turn
                     ON native_child_registrations(parent, parent_generation, parent_turn_id);
CREATE TABLE child_process_counts (
                     owner TEXT PRIMARY KEY,
                     observed INTEGER NOT NULL CHECK (observed >= 0),
                     exited INTEGER NOT NULL CHECK (exited BETWEEN 0 AND observed)
                 ) WITHOUT ROWID;
CREATE TRIGGER retain_removed_child_process AFTER DELETE ON processes
                     WHEN OLD.role = 'child' OR OLD.observed_as_child = 1
                     BEGIN
                         INSERT INTO child_process_counts (owner, observed, exited)
                         VALUES (OLD.owner, 1, OLD.state = 'exited')
                         ON CONFLICT(owner) DO UPDATE SET
                             observed = observed + 1, exited = exited + excluded.exited;
                     END;
CREATE INDEX messages_prune_legacy_advisory_unread
                     ON messages(admitted_at, id)
                     WHERE read_at IS NULL
                       AND sender IN ('owner', 'swarm') AND thread GLOB 'attention-*-advisory'
     AND (text GLOB ('Eliot attention report for Agent a' || recipient || ' generation *. Incident *')
          OR text GLOB ('Eliot attention recovery for Agent a' || recipient || ' generation *. Incident *'))
     AND text GLOB '*See the structured x.user.agent.attention event for details.';
CREATE TABLE harness_checks (
                     harness TEXT PRIMARY KEY CHECK(harness <> ''),
                     installed_version TEXT NOT NULL DEFAULT '',
                     outcome TEXT NOT NULL DEFAULT 'not_checked'
                         CHECK(outcome IN ('not_checked', 'passed', 'failed')),
                     not_checked_reason TEXT
                         CHECK(not_checked_reason IS NULL
                             OR not_checked_reason IN
                                 ('new_version', 'quota', 'no_cheap_profile', 'route_unavailable',
                                  'transient_failure', 'unconfirmed_failure', 'attempt_limit')),
                     checked_version TEXT NOT NULL DEFAULT '',
                     checked_at INTEGER NOT NULL DEFAULT 0 CHECK(checked_at >= 0),
                     check_profile TEXT,
                     failure_step TEXT
                         CHECK(failure_step IS NULL
                             OR failure_step IN ('launch', 'turn_with_tool_call',
                                 'steer', 'stop', 'resume', 'select_profile')),
                     failure_error TEXT,
                     attempted_version TEXT,
                     attempted_at INTEGER NOT NULL DEFAULT 0 CHECK(attempted_at >= 0),
                     automatic_blocked INTEGER NOT NULL DEFAULT 0
                         CHECK(automatic_blocked IN (0, 1)),
                     updated_at INTEGER NOT NULL DEFAULT 0 CHECK(updated_at >= 0)
                 );
CREATE TABLE harness_check_history (
                     harness TEXT NOT NULL,
                     version_key TEXT NOT NULL,
                     checked_version TEXT NOT NULL,
                     checked_at INTEGER NOT NULL,
                     outcome TEXT NOT NULL CHECK(outcome IN ('passed', 'failed')),
                     check_profile TEXT,
                     failure_step TEXT,
                     failure_error TEXT,
                     PRIMARY KEY (harness, version_key)
                 ) WITHOUT ROWID;
CREATE TABLE harness_check_attempts (
                     harness TEXT NOT NULL,
                     version_key TEXT NOT NULL,
                     attempts INTEGER NOT NULL CHECK (attempts BETWEEN 0 AND 2),
                     retry_at INTEGER NOT NULL DEFAULT 0,
                     first_failure TEXT,
                     PRIMARY KEY (harness, version_key)
                 ) WITHOUT ROWID;
CREATE TABLE git_checkpoints (
                     agent INTEGER NOT NULL,
                     generation INTEGER NOT NULL,
                     state TEXT NOT NULL CHECK(state IN ('none','snapshot','clean','failed')),
                     trigger TEXT,
                     turn_id TEXT,
                     head TEXT,
                     checkpoint_ref TEXT,
                     oid TEXT,
                     fingerprint TEXT,
                     paths TEXT NOT NULL DEFAULT '[]',
                     paths_truncated INTEGER NOT NULL DEFAULT 0,
                     withheld TEXT NOT NULL DEFAULT '[]',
                     withheld_truncated INTEGER NOT NULL DEFAULT 0,
                     captured_bytes INTEGER NOT NULL DEFAULT 0,
                     session_end_pending INTEGER NOT NULL DEFAULT 0,
                     error TEXT,
                     task_ref TEXT,
                     journaled_through INTEGER NOT NULL DEFAULT 0,
                     updated_at INTEGER NOT NULL, task_command TEXT, inherited_task_command TEXT,
                     PRIMARY KEY(agent, generation)
                 );
CREATE INDEX git_checkpoints_session_end ON git_checkpoints(agent, generation)
                     WHERE session_end_pending = 1;
CREATE INDEX work_truth_events_window ON events(kind, ts, seq)
                     WHERE kind = 'git.checkpoint' OR kind = 'handoff.settled';
CREATE TABLE agent_successors (
                     agent INTEGER PRIMARY KEY,
                     generation INTEGER NOT NULL,
                     successor INTEGER NOT NULL
                 );
CREATE INDEX agent_successors_successor ON agent_successors(successor);
CREATE TABLE switch_checkout_owners (
    checkout_key TEXT PRIMARY KEY NOT NULL,
    checkout_root TEXT NOT NULL,
    agent INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    switch_command TEXT,
    updated_at INTEGER NOT NULL
);
CREATE INDEX switch_checkout_owners_agent
    ON switch_checkout_owners(agent, generation);
CREATE TABLE handoff_task_lineages (
    agent INTEGER NOT NULL,
    generation INTEGER NOT NULL CHECK (generation >= 0),
    lineage_agent INTEGER NOT NULL CHECK (lineage_agent > 0),
    successor_agent INTEGER CHECK (successor_agent IS NULL OR successor_agent > 0),
    PRIMARY KEY (agent, generation)
);
CREATE INDEX handoff_task_lineages_lineage
    ON handoff_task_lineages(lineage_agent, agent, generation);
CREATE TABLE automatic_handoff_budgets (
    lineage_agent INTEGER PRIMARY KEY CHECK (lineage_agent > 0),
    automatic_attempts INTEGER NOT NULL DEFAULT 0 CHECK (automatic_attempts >= 0),
    last_agent INTEGER,
    last_generation INTEGER,
    last_switch_command TEXT,
    last_state TEXT CHECK (last_state IS NULL OR last_state IN
        ('reserved', 'rejected', 'refused', 'failed', 'unknown', 'applied')),
    last_updated_at INTEGER, withheld_fresh_session_at INTEGER,
    CHECK (
        (last_state IS NULL AND last_agent IS NULL AND last_generation IS NULL
            AND last_updated_at IS NULL)
        OR
        (last_state IS NOT NULL AND last_agent IS NOT NULL
            AND last_generation IS NOT NULL AND last_updated_at IS NOT NULL)
    )
);
CREATE TABLE git_work_tasks (
    agent INTEGER NOT NULL,
    generation INTEGER NOT NULL CHECK (generation >= 0),
    task_command TEXT NOT NULL,
    task_ref TEXT NOT NULL,
    principal TEXT,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (agent, generation, task_command)
);
CREATE INDEX switch_checkout_owners_switch_command ON switch_checkout_owners(switch_command)
WHERE switch_command IS NOT NULL;
CREATE TABLE git_checkpoint_restore_points (
    agent INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    task_ref TEXT NOT NULL,
    checkpoint_ref TEXT NOT NULL,
    oid TEXT NOT NULL,
    PRIMARY KEY (agent, generation, task_ref)
) WITHOUT ROWID;
CREATE INDEX messages_pending_wake ON messages(recipient)
             WHERE read_at IS NULL AND wake = 1;
CREATE INDEX attention_successful_turns ON turns(agent, completed_at DESC, turn_id DESC)
             WHERE state = 'completed' AND outcome = 'success'
               AND started_at > 0 AND completed_at >= started_at;
CREATE INDEX mail_restart_events ON events(agent, generation, kind)
    WHERE kind IN ('agent.lost', 'agent.stopped');
CREATE TABLE mail_notice_revision (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    revision INTEGER NOT NULL
);
CREATE TRIGGER mail_notice_revision_messages_insert AFTER INSERT ON messages
WHEN NEW.read_at IS NULL AND NEW.wake = 1
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_messages_delete AFTER DELETE ON messages
WHEN OLD.read_at IS NULL AND OLD.wake = 1
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_messages_update
AFTER UPDATE OF recipient, recipient_generation, read_at, wake, inline_wake_retries, thread, sender, delivery_id ON messages
WHEN ((OLD.read_at IS NULL AND OLD.wake = 1) OR (NEW.read_at IS NULL AND NEW.wake = 1))
 AND (OLD.recipient IS NOT NEW.recipient
  OR OLD.recipient_generation IS NOT NEW.recipient_generation
  OR OLD.read_at IS NOT NEW.read_at OR OLD.wake IS NOT NEW.wake
  OR OLD.inline_wake_retries IS NOT NEW.inline_wake_retries
  OR OLD.thread IS NOT NEW.thread OR OLD.sender IS NOT NEW.sender
  OR OLD.delivery_id IS NOT NEW.delivery_id)
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_agents_insert AFTER INSERT ON agents
WHEN EXISTS (SELECT 1 FROM messages m WHERE m.recipient = NEW.id AND m.read_at IS NULL AND m.wake = 1)
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_agents_delete AFTER DELETE ON agents
WHEN EXISTS (SELECT 1 FROM messages m WHERE m.recipient = OLD.id AND m.read_at IS NULL AND m.wake = 1)
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_agents_update
AFTER UPDATE OF state, archived, observe_only, generation, capacity_generation ON agents
WHEN (OLD.state IS NOT NEW.state OR OLD.archived IS NOT NEW.archived
  OR OLD.observe_only IS NOT NEW.observe_only OR OLD.generation IS NOT NEW.generation
  OR OLD.capacity_generation IS NOT NEW.capacity_generation)
 AND EXISTS (SELECT 1 FROM messages m WHERE m.recipient = NEW.id AND m.read_at IS NULL AND m.wake = 1)
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_notices_insert AFTER INSERT ON mail_notices
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_notices_delete AFTER DELETE ON mail_notices
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_notices_update
AFTER UPDATE OF recipient, last_notice_at ON mail_notices
WHEN OLD.recipient IS NOT NEW.recipient OR OLD.last_notice_at IS NOT NEW.last_notice_at
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_attention_wakes_insert AFTER INSERT ON attention_wakes
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_attention_wakes_delete AFTER DELETE ON attention_wakes
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_attention_wakes_update
AFTER UPDATE OF recipient, thread ON attention_wakes
WHEN OLD.recipient IS NOT NEW.recipient OR OLD.thread IS NOT NEW.thread
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_events_insert AFTER INSERT ON events
WHEN NEW.kind IN ('agent.lost', 'agent.stopped', 'x.user.agent.attention')
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_events_delete AFTER DELETE ON events
WHEN OLD.kind IN ('agent.lost', 'agent.stopped', 'x.user.agent.attention')
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_events_update
AFTER UPDATE OF ts, kind, agent, generation, data ON events
WHEN (OLD.kind IN ('agent.lost', 'agent.stopped', 'x.user.agent.attention')
   OR NEW.kind IN ('agent.lost', 'agent.stopped', 'x.user.agent.attention'))
 AND (OLD.ts IS NOT NEW.ts OR OLD.kind IS NOT NEW.kind OR OLD.agent IS NOT NEW.agent
   OR OLD.generation IS NOT NEW.generation OR OLD.data IS NOT NEW.data)
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_commands_insert AFTER INSERT ON commands
WHEN EXISTS (SELECT 1 FROM messages m WHERE m.recipient = NEW.target AND m.read_at IS NULL AND m.wake = 1 AND m.sender = 'swarm')
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_commands_delete AFTER DELETE ON commands
WHEN EXISTS (SELECT 1 FROM messages m WHERE m.recipient = OLD.target AND m.read_at IS NULL AND m.wake = 1 AND m.sender = 'swarm')
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TRIGGER mail_notice_revision_commands_update
AFTER UPDATE OF target, generation, verb, principal, state, created_at, outcome ON commands
WHEN (OLD.target IS NOT NEW.target OR OLD.generation IS NOT NEW.generation
  OR OLD.verb IS NOT NEW.verb OR OLD.principal IS NOT NEW.principal
  OR OLD.state IS NOT NEW.state OR OLD.created_at IS NOT NEW.created_at
  OR OLD.outcome IS NOT NEW.outcome)
 AND EXISTS (SELECT 1 FROM messages m WHERE m.recipient IN (OLD.target, NEW.target)
             AND m.read_at IS NULL AND m.wake = 1 AND m.sender = 'swarm')
BEGIN UPDATE mail_notice_revision SET revision = revision + 1 WHERE singleton = 1; END;
CREATE TABLE checkpoint_restore_intents (
                 id TEXT PRIMARY KEY NOT NULL REFERENCES writes(id),
                 workspace TEXT NOT NULL UNIQUE,
                 common_dir TEXT NOT NULL,
                 writer_boot TEXT,
                 applying INTEGER NOT NULL DEFAULT 0,
                 writer_identity TEXT
             , writer_namespace TEXT, custody_error TEXT);
CREATE INDEX checkpoint_restore_common_dir
                 ON checkpoint_restore_intents(common_dir);
CREATE TABLE failed_generation_exits (
                 agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                 generation INTEGER NOT NULL,
                 basis TEXT NOT NULL CHECK(basis IN ('owner_asserted_exit','verified_generation_job_exit','start_never_spawned')),
                 reason TEXT NOT NULL,
                 resolved_at INTEGER NOT NULL,
                 PRIMARY KEY(agent, generation)
             );
CREATE INDEX owner_inbox_resume_failures ON commands(id, updated_at)
                   WHERE verb = 'resume' AND principal = 'owner'
                     AND state IN ('rejected', 'failed');
CREATE INDEX attention_native_turn_activity
                 ON events(agent, generation, json_extract(data, '$.turn_id'), seq, ts, source)
                 WHERE native_id IS NOT NULL
                   AND source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                   AND kind IN ('turn.started', 'turn.completed', 'message.completed',
                                'tool.started', 'tool.completed', 'request.opened',
                                'request.resolved', 'request.closed');
CREATE TABLE "harness_auth" (
                harness TEXT PRIMARY KEY,
                revision TEXT NOT NULL,
                phase TEXT NOT NULL CHECK (phase IN
                    ('queued', 'claimed', 'open', 'closed', 'failed', 'unsupported', 'unknown')),
                first_seen INTEGER NOT NULL,
                attempt TEXT,
                claim_until INTEGER NOT NULL DEFAULT 0,
                console_pid INTEGER,
                console_start INTEGER,
                recovered INTEGER NOT NULL DEFAULT 0,
                retry_at INTEGER NOT NULL DEFAULT 0,
                signed_out INTEGER NOT NULL,
                resolved INTEGER NOT NULL DEFAULT 0
             );
CREATE TABLE "harness_auth_holds" (
                harness TEXT NOT NULL REFERENCES "harness_auth"(harness),
                scope TEXT NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY(harness, scope)
             );
CREATE INDEX attention_turn_endpoints
    ON events(agent, generation, kind, CAST(json_extract(data, '$.turn_id') AS TEXT),
              json_extract(data, '$.turn_id'), seq)
    WHERE kind = 'turn.started' OR kind = 'turn.completed';
CREATE INDEX events_generation_custody ON events(agent, generation, kind)
    WHERE kind = 'capacity.released' OR kind = 'agent.handed_off';
CREATE INDEX project_overview_git ON events(agent, generation, seq DESC)
                   WHERE source = 'git' AND kind = 'git.changed';
CREATE TABLE broken_native_sessions (
                    agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                    generation INTEGER NOT NULL,
                    command_id TEXT NOT NULL,
                    recorded_at INTEGER NOT NULL,
                    PRIMARY KEY (agent, generation)
                 );
CREATE INDEX broken_native_sessions_recent ON broken_native_sessions(recorded_at DESC);
CREATE TABLE child_cleanup (
                     child INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                     child_generation INTEGER NOT NULL CHECK(child_generation > 0),
                     parent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                     parent_generation INTEGER NOT NULL CHECK(parent_generation > 0),
                     stop_id TEXT NOT NULL,
                     not_before INTEGER NOT NULL CHECK(not_before >= 0),
                     state TEXT NOT NULL CHECK(state IN ('pending','kept','removed')),
                     reason TEXT NOT NULL,
                     detail TEXT,
                     plan_id TEXT, apply_id TEXT, notice_id TEXT,
                     notice_delivered INTEGER NOT NULL DEFAULT 0 CHECK(notice_delivered IN (0,1)),
                     PRIMARY KEY(child, child_generation),
                     CHECK((plan_id IS NULL AND apply_id IS NULL AND notice_id IS NULL)
                        OR (plan_id IS NOT NULL AND apply_id IS NOT NULL AND notice_id IS NOT NULL))
                 ) WITHOUT ROWID;
CREATE INDEX child_cleanup_due ON child_cleanup(not_before, child, child_generation)
                     WHERE state = 'pending' OR (state = 'kept' AND notice_delivered = 0);
CREATE TABLE restart_deferred_sends (
               command_id TEXT PRIMARY KEY NOT NULL REFERENCES commands(id) ON DELETE CASCADE,
               restart_id TEXT NOT NULL,
               native_scope TEXT NOT NULL,
               native_ref TEXT NOT NULL,
               sealed INTEGER NOT NULL DEFAULT 0 CHECK (sealed IN (0, 1))
             );
CREATE INDEX commands_next_input_context_expiry
                 ON commands(json_extract(args, '$.expires_at_ms'))
                 WHERE verb='inject' AND state IN ('accepted','queued')
                   AND target IS NOT NULL AND generation IS NOT NULL AND turn_id IS NULL
                   AND json_extract(args, '$.point')='next_input'
                   AND json_type(args, '$.expires_at_ms')='integer';
CREATE INDEX commands_retained_unknown_page ON commands(created_at)
  WHERE state = 'unknown' AND target IS NOT NULL AND generation IS NOT NULL;
CREATE INDEX owner_inbox_resume_tip ON commands(target, generation, created_at)
  WHERE verb = 'resume' AND principal = 'owner' AND state <> 'cancelled';
CREATE INDEX owner_inbox_unknown_receipt
  ON events(CAST(json_extract(data, '$.command_id') AS TEXT), seq)
  WHERE kind = 'command.unknown';
CREATE INDEX agents_list_visible ON agents(archived, id)
  WHERE json_type(profile_snapshot, '$._harness_check') IS NULL;
CREATE INDEX commands_pending_send_page ON commands(target, generation, created_at, id)
  WHERE verb = 'send' AND state IN ('accepted', 'queued');
CREATE INDEX owner_inbox_ordinary_agent ON agents(id, updated_at)
  WHERE json_type(profile_snapshot, '$._harness_check') IS NULL;
CREATE TABLE var_scope_revisions (
    scope TEXT PRIMARY KEY,
    revision INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE git_work_task_revisions (
    agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    generation INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    PRIMARY KEY(agent, generation)
) WITHOUT ROWID;
CREATE TRIGGER git_work_task_revision_insert AFTER INSERT ON git_work_tasks
BEGIN
    INSERT INTO git_work_task_revisions VALUES (NEW.agent, NEW.generation, 1)
    ON CONFLICT(agent,generation) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER git_work_task_revision_binding
AFTER UPDATE OF task_ref, principal ON git_work_tasks
WHEN NEW.task_ref IS NOT OLD.task_ref OR NEW.principal IS NOT OLD.principal
BEGIN
    INSERT INTO git_work_task_revisions VALUES (NEW.agent, NEW.generation, 1)
    ON CONFLICT(agent,generation) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER git_work_task_revision_delete AFTER DELETE ON git_work_tasks
WHEN EXISTS (SELECT 1 FROM agents WHERE id=OLD.agent)
BEGIN
    INSERT INTO git_work_task_revisions VALUES (OLD.agent, OLD.generation, 1)
    ON CONFLICT(agent,generation) DO UPDATE SET revision=revision+1;
END;
CREATE INDEX usage_daemon_tool_pairs ON events(
                      agent, generation, json_extract(data, '$.turn_id'),
                      json_extract(data, '$.call_id'), kind, json_extract(data, '$.status'), seq)
                 WHERE source = 'daemon' AND kind IN ('tool.started', 'tool.completed')
                   AND json_extract(data, '$.origin') = 'swarm_mcp'
                   AND json_extract(data, '$.tool') = 'swarm'
                   AND json_type(data, '$.turn_id') = 'text';
CREATE INDEX autonomy_activity_shell_window ON events(
         ts, seq, agent, json_extract(data, '$.tool'), json_extract(data, '$.command'),
         COALESCE(json_extract(data, '$.command_truncated'), 0))
     WHERE kind = 'tool.started' AND source <> 'daemon'
         AND lower(json_extract(data, '$.tool')) IN (
             'commandexecution', 'bash', 'powershell', 'exec_command', 'shell',
             'usershell', 'run_command', 'run command'
         );
CREATE TABLE usage_context_observations (
             seq INTEGER PRIMARY KEY REFERENCES events(seq) ON DELETE CASCADE,
             agent INTEGER NOT NULL,
             generation INTEGER NOT NULL,
             ts INTEGER NOT NULL,
             tokens INTEGER,
             error TEXT
         );
CREATE INDEX usage_context_observation_pairs
           ON usage_context_observations(agent, generation);
CREATE TABLE switch_child_id_reservations (
                     id TEXT PRIMARY KEY NOT NULL,
                     switch_command TEXT NOT NULL REFERENCES commands(id) ON DELETE CASCADE,
                     kind TEXT NOT NULL CHECK(kind IN ('launch','handoff'))
                 ) WITHOUT ROWID;
CREATE TRIGGER switch_child_id_commands BEFORE INSERT ON commands
                   WHEN EXISTS(SELECT 1 FROM switch_child_id_reservations WHERE id=NEW.id)
                   BEGIN SELECT RAISE(ABORT,'switch_child_id_reserved'); END;
CREATE TRIGGER switch_child_id_writes BEFORE INSERT ON writes
                   WHEN EXISTS(SELECT 1 FROM switch_child_id_reservations WHERE id=NEW.id)
                   BEGIN SELECT RAISE(ABORT,'switch_child_id_reserved'); END;
CREATE INDEX organization_registration_checkout ON project_registrations({checkout});
CREATE INDEX organization_registration_common ON project_registrations({common});
CREATE TABLE organization_membership (
             agent INTEGER PRIMARY KEY NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
             project TEXT
         ) WITHOUT ROWID;
CREATE INDEX organization_membership_project ON organization_membership(project, agent);
CREATE INDEX organization_workspace_borrowers ON agents(workspace) WHERE workspace IS NOT NULL;
CREATE TRIGGER organization_agent_insert AFTER INSERT ON agents
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE agent IN (
             WITH changed(id) AS MATERIALIZED (SELECT NEW.id)
             SELECT id FROM changed
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.parent = c.id
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.root = c.id
         )
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_agent_update
             AFTER UPDATE OF project, workspace, chat, parent, root ON agents
             WHEN OLD.project IS NOT NEW.project OR OLD.workspace IS NOT NEW.workspace
               OR OLD.chat IS NOT NEW.chat OR OLD.parent IS NOT NEW.parent OR OLD.root IS NOT NEW.root
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE agent IN (
             WITH changed(id) AS MATERIALIZED (SELECT NEW.id)
             SELECT id FROM changed
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.parent = c.id
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.root = c.id
         )
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_agent_delete AFTER DELETE ON agents
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE agent IN (
             WITH changed(id) AS MATERIALIZED (SELECT OLD.id)
             SELECT id FROM changed
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.parent = c.id
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.root = c.id
         )
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_overlay_insert AFTER INSERT ON chat_organization
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE agent = NEW.agent
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_overlay_update AFTER UPDATE OF agent, project_link ON chat_organization
             WHEN OLD.agent IS NOT NEW.agent OR OLD.project_link IS NOT NEW.project_link
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE agent IN (OLD.agent, NEW.agent)
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_overlay_delete AFTER DELETE ON chat_organization
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE agent = OLD.agent
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_registration_insert AFTER INSERT ON project_registrations
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE 1
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_registration_update
             AFTER UPDATE OF id, checkout, repo_common_dir ON project_registrations
             WHEN OLD.id IS NOT NEW.id OR OLD.checkout IS NOT NEW.checkout
               OR OLD.repo_common_dir IS NOT NEW.repo_common_dir
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE 1
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_registration_delete AFTER DELETE ON project_registrations
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE 1
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE INDEX turns_assignment_usage ON turns (
                     json_extract(assignment_usage, '$.project'),
                     json_extract(assignment_usage, '$.epoch'), insertion_seq
                 ) WHERE assignment_usage IS NOT NULL;
CREATE INDEX turns_unattributed_usage ON turns(agent, insertion_seq)
                     WHERE assignment_usage IS NULL;
CREATE INDEX autonomy_unknown_turns_window
    ON events(ts, seq) WHERE kind = 'turn.unknown';
CREATE INDEX autonomy_launch_intents_window
    ON writes(created_at, id) WHERE method = 'launch.enqueue';
CREATE INDEX autonomy_integrations_window
    ON commands(updated_at, id) WHERE verb = 'git.integrate' AND state = 'applied';
CREATE INDEX events_handoff_generation ON events(agent, generation, seq)
                 WHERE kind IN ('handoff.queued', 'handoff.settled', 'handoff.waiting');
CREATE INDEX events_diagnose_stopped ON events(agent, generation, seq)
                 WHERE kind = 'agent.stopped';
CREATE INDEX events_diagnose_resume_blocked ON events(agent, generation, seq)
                 WHERE kind = 'agent.restart_resume_blocked';
CREATE INDEX events_diagnose_failover ON events(agent, generation, seq)
                 WHERE kind IN ('provider.failover_queued', 'provider.failover_settled');
CREATE INDEX agents_first_owner_command ON agents(first_owner_command)
                     WHERE first_owner_command IS NOT NULL;
CREATE INDEX owner_inbox_goal_status ON goals(agent, mode, generation, revision)
                     WHERE json_extract(state,'$.status') IN ('active','blocked')
                        OR (json_extract(state,'$.status') = 'paused'
                            AND json_extract(state,'$.paused_reason') = 'unsuccessful_turn_deferral_limit');
CREATE TABLE event_prune_coverage (
                         agent INTEGER NOT NULL,
                         kind TEXT NOT NULL,
                         source TEXT NOT NULL,
                         var_scope TEXT NOT NULL,
                         seq INTEGER NOT NULL CHECK (seq > 0),
                         legacy_agent_hi INTEGER NOT NULL DEFAULT 0,
                         PRIMARY KEY (agent, kind, source, var_scope)
                     ) WITHOUT ROWID;
CREATE INDEX agents_routing_account ON agents(routing_account)
                     WHERE routing_account IS NOT NULL;
CREATE TABLE tasks (
                     id TEXT PRIMARY KEY,
                     rev INTEGER NOT NULL CHECK (rev > 0),
                     status TEXT NOT NULL,
                     gen INTEGER NOT NULL DEFAULT 0 CHECK (gen >= 0),
                     request TEXT NOT NULL,
                     scope TEXT NOT NULL,
                     kind TEXT NOT NULL,
                     mode TEXT NOT NULL,
                     review INTEGER NOT NULL,
                     depends TEXT NOT NULL,
                     prev_status TEXT,
                     held_reason TEXT,
                     held_reason_before TEXT,
                     gate_wait TEXT,
                     pending TEXT NOT NULL DEFAULT '[]',
                     pending_edit_id TEXT,
                     parent TEXT REFERENCES tasks(id),
                     children TEXT NOT NULL DEFAULT '[]',
                     plan_ready INTEGER NOT NULL DEFAULT 0,
                     plan_pending_id TEXT,
                     budget_root_id TEXT NOT NULL REFERENCES tasks(id),
                     split_by_attempt_id TEXT,
                     creation_workflow_rev INTEGER NOT NULL CHECK (creation_workflow_rev > 0),
                     workflow_rev INTEGER,
                     policy_rev INTEGER,
                     queue_ticket INTEGER NOT NULL DEFAULT 0,
                     hard INTEGER NOT NULL DEFAULT 0,
                     attempts_left INTEGER NOT NULL CHECK (attempts_left >= 0),
                     wall_left_ms INTEGER NOT NULL CHECK (wall_left_ms >= 0),
                     usd_left REAL,
                     counters TEXT NOT NULL,
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL
                 , project_id TEXT NOT NULL DEFAULT '', current_attempt_id TEXT, provider_wait_scope TEXT, done_seq INTEGER NOT NULL DEFAULT 0, result TEXT CHECK (result IS NULL OR json_valid(result)), merged_oid TEXT, verdict_workflow_rev INTEGER, verdict_publication_rev INTEGER, terminal_seq INTEGER, terminal_kind TEXT, terminal_rev INTEGER, terminal_gen INTEGER, rejected_review TEXT, rejected_review_rev INTEGER, rejected_acceptance TEXT, rejected_acceptance_rev INTEGER, rejected_acceptance_gen INTEGER) WITHOUT ROWID;
CREATE TABLE task_admissions (
                     id TEXT PRIMARY KEY,
                     principal TEXT NOT NULL,
                     method TEXT NOT NULL,
                     digest BLOB NOT NULL,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     receipt TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 , control_seq INTEGER, control_hash TEXT, control_record TEXT, gate_depends TEXT) WITHOUT ROWID;
CREATE TABLE export_pending (
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     rev INTEGER NOT NULL CHECK (rev > 0),
                     parent_rev INTEGER,
                     definition TEXT NOT NULL,
                     exported_oid TEXT,
                     blocked_reason TEXT,
                     notice_id TEXT,
                     notice_applied INTEGER NOT NULL DEFAULT 0,
                     PRIMARY KEY(task_id, rev),
                     FOREIGN KEY(task_id, parent_rev) REFERENCES export_pending(task_id, rev),
                     CHECK ((rev = 1 AND parent_rev IS NULL)
                         OR (rev > 1 AND parent_rev IS NOT NULL AND parent_rev = rev - 1))
                 ) WITHOUT ROWID;
CREATE INDEX export_pending_unpublished ON export_pending(task_id, rev)
                     WHERE exported_oid IS NULL;
CREATE INDEX export_pending_unnotified ON export_pending(task_id, rev)
                     WHERE blocked_reason IS NOT NULL AND notice_applied = 0;
CREATE TABLE route_qualifications (
                     request_id TEXT NOT NULL UNIQUE,
                     route_id TEXT NOT NULL,
                     task_id TEXT,
                     target TEXT NOT NULL CHECK (json_valid(target)),
                     result TEXT CHECK (json_valid(result))
                 );
CREATE INDEX route_qualifications_latest ON route_qualifications(route_id)
                     WHERE result IS NOT NULL;
CREATE INDEX task_admissions_claim_latest ON task_admissions(task_id,created_at DESC,id DESC)
                   WHERE method='task.claim';
CREATE UNIQUE INDEX task_admissions_control_seq ON task_admissions(control_seq)
                     WHERE control_seq IS NOT NULL;
CREATE INDEX task_admissions_control_pending ON task_admissions(control_seq)
                     WHERE control_record IS NOT NULL;
CREATE UNIQUE INDEX events_task_runtime_native
                     ON events(task_id, task_gen, attempt_id, runtime_id, native_id)
                     WHERE task_id IS NOT NULL AND native_id IS NOT NULL;
CREATE UNIQUE INDEX messages_open_owner_wait ON messages(thread)
                     WHERE recipient=0 AND owner_wait_closed_at IS NULL;
CREATE INDEX tasks_provider_wait ON tasks(provider_wait_scope,id)
                     WHERE status='held' AND provider_wait_scope IS NOT NULL;
CREATE INDEX events_task_provider_turn ON events(seq)
                     WHERE kind='turn.completed' AND source='runtime'
                       AND task_id IS NOT NULL AND native_id IS NOT NULL;
CREATE TABLE task_provider_cursor (
                     id INTEGER PRIMARY KEY CHECK(id=1),
                     seq INTEGER NOT NULL CHECK(seq>=0)
                 );
CREATE TABLE provider_route_streaks (
                     scope TEXT PRIMARY KEY,
                     failed_turns INTEGER NOT NULL CHECK(failed_turns>0)
                 ) WITHOUT ROWID;
CREATE INDEX events_task_done ON events(json_extract(data,'$.task_id'),seq)
                     WHERE kind='task.done_submitted';
CREATE TABLE check_runs (
                     id TEXT PRIMARY KEY,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     rev INTEGER NOT NULL,
                     gen INTEGER NOT NULL,
                     attempt_id TEXT NOT NULL,
                     subject_key TEXT NOT NULL,
                     check_id TEXT NOT NULL,
                     attempt_n INTEGER NOT NULL CHECK (attempt_n > 0),
                     status TEXT NOT NULL CHECK (status IN
                         ('queued','running','passed','failed','error','superseded')),
                     command TEXT NOT NULL CHECK (json_valid(command)),
                     exit_code INTEGER,
                     output_digest TEXT,
                     findings TEXT,
                     reason TEXT,
                     started_at INTEGER,
                     finished_at INTEGER, detector_fingerprint TEXT, local_receipt TEXT
                     CHECK(local_receipt IS NULL OR json_valid(local_receipt)), ci_receipt TEXT
                     CHECK(ci_receipt IS NULL OR json_valid(ci_receipt)),
                     UNIQUE(task_id,rev,gen,subject_key,check_id,attempt_n),
                     FOREIGN KEY(task_id,gen,attempt_id) REFERENCES task_attempts(task_id,gen,attempt_id)
                 ) WITHOUT ROWID;
CREATE INDEX check_runs_pending ON check_runs(task_id, status)
                     WHERE status IN ('queued','running');
CREATE TABLE task_counter_observations (
                     attempt_id TEXT NOT NULL REFERENCES task_attempts(attempt_id),
                     runtime_id TEXT NOT NULL,
                     native_turn_id TEXT NOT NULL,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     rev INTEGER NOT NULL,
                     gen INTEGER NOT NULL,
                     source_seq INTEGER NOT NULL UNIQUE,
                     digest BLOB NOT NULL,
                     snapshot TEXT CHECK(snapshot IS NULL OR json_valid(snapshot)),
                     applied INTEGER NOT NULL CHECK(applied IN (0,1)),
                     outcome TEXT NOT NULL CHECK(json_valid(outcome)),
                     PRIMARY KEY(attempt_id,runtime_id,native_turn_id)
                 ) WITHOUT ROWID;
CREATE INDEX task_counter_observations_baseline
                   ON task_counter_observations(task_id,gen,source_seq DESC)
                   WHERE applied=1 AND snapshot IS NOT NULL;
CREATE TABLE task_detector_steers (
                     op_id TEXT PRIMARY KEY,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     attempt_id TEXT NOT NULL REFERENCES task_attempts(attempt_id),
                     source_seq INTEGER NOT NULL UNIQUE REFERENCES task_counter_observations(source_seq),
                     scope TEXT NOT NULL CHECK(json_valid(scope)),
                     state TEXT NOT NULL CHECK(state IN ('planned','sending','applied','refused','unknown','superseded')),
                     updated_at INTEGER NOT NULL
                 , config_revision INTEGER
                     CHECK(config_revision >= 0), applied_turn_id TEXT
             CHECK (applied_turn_id IS NULL OR (state='applied' AND length(applied_turn_id)>0))) WITHOUT ROWID;
CREATE INDEX task_detector_steers_pending ON task_detector_steers(task_id)
                   WHERE state='planned';
CREATE TABLE task_analysis_subjects (
                     packet_digest TEXT PRIMARY KEY,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     rev INTEGER NOT NULL,
                     gen INTEGER NOT NULL,
                     subject TEXT NOT NULL CHECK(json_valid(subject)),
                     evidence TEXT NOT NULL CHECK(json_valid(evidence)),
                     executor_attempt_id TEXT NOT NULL REFERENCES task_attempts(attempt_id),
                     analyst_attempt_id TEXT REFERENCES task_attempts(attempt_id),
                     verdict TEXT CHECK(verdict IS NULL OR json_valid(verdict)),
                     closed_at INTEGER
                 ) WITHOUT ROWID;
CREATE UNIQUE INDEX task_analysis_active ON task_analysis_subjects(task_id)
                   WHERE closed_at IS NULL;
CREATE TABLE "task_attempts" (
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     gen INTEGER NOT NULL CHECK (
                         (role = 'executor' AND gen > 0)
                         OR (role IN ('manager','analyst','reviewer') AND gen >= 0)
                     ),
                     attempt_id TEXT NOT NULL UNIQUE,
                     authorized_rev INTEGER NOT NULL CHECK (authorized_rev > 0),
                     role TEXT NOT NULL CHECK (role IN ('executor','manager','analyst','reviewer')),
                     n INTEGER NOT NULL CHECK (n > 0),
                     status TEXT NOT NULL CHECK (status IN
                         ('starting','running','stopping','stopped','lost','parked')),
                     budget_charge TEXT NOT NULL CHECK (budget_charge IN
                         ('reserved','spent','released')),
                     native_work TEXT NOT NULL CHECK (native_work IN
                         ('not_observed','confirmed_absent','observed','unknown')),
                     deadline_ms INTEGER NOT NULL,
                     route_binding_json TEXT NOT NULL CHECK (json_valid(route_binding_json)),
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     independence TEXT CHECK (
                         independence IN ('other_family','other_model','same_model')),
                     PRIMARY KEY(task_id, gen, attempt_id)
                 ) WITHOUT ROWID;
CREATE TABLE "task_attempt_custody" (
                     task_id TEXT NOT NULL,
                     gen INTEGER NOT NULL,
                     attempt_id TEXT NOT NULL UNIQUE,
                     custody_namespace TEXT NOT NULL,
                     qualification_binding_json TEXT CHECK (qualification_binding_json IS NULL OR json_valid(qualification_binding_json)),
                     qualified_executable_json TEXT CHECK (qualified_executable_json IS NULL OR json_valid(qualified_executable_json)),
                     process_identity_json TEXT CHECK (process_identity_json IS NULL OR json_valid(process_identity_json)),
                     native_scope TEXT,
                     native_ref TEXT,
                     turn_id TEXT,
                     turn_start_op_id TEXT,
                     turn_start_state TEXT CHECK (turn_start_state IS NULL OR turn_start_state IN
                         ('planned','sending','unknown','applied','refused','confirmed_absent')),
                     stop_proof_json TEXT CHECK (stop_proof_json IS NULL OR json_valid(stop_proof_json)),
                     claim_deadline_rearmed INTEGER NOT NULL DEFAULT 0 CHECK (claim_deadline_rearmed IN (0, 1)),
                     updated_at INTEGER NOT NULL, workspace_id TEXT REFERENCES workspaces(id)
                 CHECK(workspace_id IS NULL OR workspace_id='task:'||attempt_id),
                     PRIMARY KEY(task_id, gen, attempt_id),
                     FOREIGN KEY(task_id, gen, attempt_id)
                         REFERENCES task_attempts(task_id, gen, attempt_id)
                 ) WITHOUT ROWID;
CREATE TABLE "task_runtime_intents" (
                     op_id TEXT PRIMARY KEY,
                     task_id TEXT NOT NULL,
                     rev INTEGER NOT NULL CHECK (rev > 0),
                     gen INTEGER NOT NULL CHECK (gen >= 0),
                     attempt_id TEXT NOT NULL,
                     kind TEXT NOT NULL CHECK (kind IN ('start','stop','readback','revision_changed')),
                     reason TEXT,
                     state TEXT NOT NULL CHECK (state IN
                         ('planned','sending','unknown','applied','refused','confirmed_absent','superseded')),
                     scope_json TEXT NOT NULL CHECK (json_valid(scope_json)),
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     credential_digest TEXT,
                     source_state TEXT NOT NULL DEFAULT 'closed'
                         CHECK (source_state IN ('open','closed')),
                     source_cursor TEXT,
                     source_last_batch_id TEXT,
                     source_last_batch_digest BLOB
                         CHECK (source_last_batch_digest IS NULL OR length(source_last_batch_digest) = 32),
                     source_last_batch_first_seq INTEGER,
                     source_last_batch_last_seq INTEGER,
                     source_runtime_id TEXT,
                     budget_wall_ms INTEGER,
                     budget_terminal_seq INTEGER,
                     budget_unknown_usd INTEGER NOT NULL DEFAULT 0, turn_config_revision INTEGER
                     CHECK(turn_config_revision >= 0), wip_json TEXT, instance_binding TEXT
             CHECK (instance_binding IS NULL OR (kind='start' AND json_valid(instance_binding))), instance_drained INTEGER NOT NULL DEFAULT 0
             CHECK (instance_drained=0 OR (instance_drained=1 AND instance_binding IS NOT NULL)),
                     FOREIGN KEY(task_id, gen, attempt_id)
                         REFERENCES task_attempts(task_id, gen, attempt_id)
                 ) WITHOUT ROWID;
CREATE INDEX task_attempts_account_occupied ON task_attempts(
                     json_extract(route_binding_json,'$.account_id'), status)
                   WHERE status IN ('starting','running','stopping','lost');
CREATE INDEX task_runtime_intents_pending ON task_runtime_intents(state, task_id, gen)
                   WHERE state IN ('planned','sending','unknown');
CREATE UNIQUE INDEX task_runtime_intents_credential_digest
                     ON task_runtime_intents(credential_digest)
                   WHERE credential_digest IS NOT NULL;
CREATE UNIQUE INDEX task_runtime_intents_active_credential
                     ON task_runtime_intents(task_id, gen, attempt_id)
                   WHERE credential_digest IS NOT NULL;
CREATE UNIQUE INDEX assignment_admissions_task
                   ON assignment_admissions(task_id)
                   WHERE task_id IS NOT NULL;
CREATE TABLE "agent_config" (
                     scope_kind TEXT NOT NULL DEFAULT 'agent_generation',
                     agent INTEGER REFERENCES agents(id),
                     task_id TEXT,
                     generation INTEGER NOT NULL CHECK(generation >= 0),
                     attempt_id TEXT,
                     revision INTEGER NOT NULL CHECK(revision > 0),
                     requested TEXT NOT NULL,
                     effective TEXT NOT NULL,
                     application TEXT NOT NULL CHECK(application = 'next_turn'),
                     provenance TEXT NOT NULL CHECK(provenance IN ('configure', 'inherited_from')),
                     command_id TEXT UNIQUE REFERENCES commands(id),
                     task_op_id TEXT UNIQUE REFERENCES task_admissions(id),
                     created_at INTEGER NOT NULL,
                     UNIQUE(agent, generation, revision),
                     UNIQUE(task_id, generation, attempt_id, revision),
                     FOREIGN KEY(task_id, generation, attempt_id)
                         REFERENCES task_attempts(task_id, gen, attempt_id),
                     CHECK((scope_kind = 'agent_generation' AND agent IS NOT NULL AND generation > 0
                            AND command_id IS NOT NULL AND task_id IS NULL AND attempt_id IS NULL AND task_op_id IS NULL)
                        OR (scope_kind = 'task_attempt' AND task_id IS NOT NULL AND attempt_id IS NOT NULL
                            AND task_op_id IS NOT NULL AND agent IS NULL AND command_id IS NULL AND provenance = 'configure'))
                 );
CREATE TABLE trigger_checkpoints (
                     trigger_id TEXT PRIMARY KEY NOT NULL,
                     revision INTEGER NOT NULL CHECK (revision > 0),
                     cursor INTEGER NOT NULL CHECK (cursor >= 0),
                     enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
                     retired INTEGER NOT NULL DEFAULT 0 CHECK (retired IN (0, 1)),
                     disabled_reason TEXT,
                     pending_id TEXT UNIQUE,
                     pending_revision INTEGER,
                     pending_cursor INTEGER,
                     pending_event_seq INTEGER,
                     CHECK ((pending_id IS NULL AND pending_revision IS NULL AND pending_cursor IS NULL
                             AND pending_event_seq IS NULL)
                         OR (pending_id IS NOT NULL AND pending_revision IS NOT NULL AND pending_cursor IS NOT NULL
                             AND pending_revision BETWEEN 1 AND revision AND pending_cursor >= 0
                             AND (pending_event_seq IS NULL OR pending_event_seq = pending_cursor)))
                 ) WITHOUT ROWID;
CREATE INDEX events_task_turn_progress ON events(task_id,task_gen,attempt_id,runtime_id,seq DESC)
                    WHERE task_id IS NOT NULL AND family IN ('turn','message','tool','request');
CREATE TABLE "accepted_definitions" (
                     kind TEXT NOT NULL CHECK (kind IN ('routes', 'workflow', 'triggers', 'config')),
                     revision INTEGER NOT NULL CHECK (revision > 0),
                     definition TEXT NOT NULL CHECK (json_valid(definition)), codec_version INTEGER NOT NULL
                     DEFAULT 0 CHECK (codec_version >= 0),
                     PRIMARY KEY (kind, revision)
                 ) WITHOUT ROWID;
CREATE TABLE external_call_id_policy (
                     singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                     expired_through_ms INTEGER NOT NULL
                 );
CREATE TABLE task_remote_runtimes (
                     op_id TEXT PRIMARY KEY,
                     swarm_task_id TEXT NOT NULL,
                     rev INTEGER NOT NULL,
                     gen INTEGER NOT NULL,
                     attempt_id TEXT NOT NULL,
                     scope_json TEXT NOT NULL CHECK (json_valid(scope_json)),
                     vendor TEXT NOT NULL,
                     repository_owner TEXT NOT NULL,
                     repository_name TEXT NOT NULL,
                     repository_id INTEGER NOT NULL CHECK (repository_id > 0),
                     forge_binding TEXT NOT NULL,
                     account_id TEXT NOT NULL,
                     launch_marker TEXT NOT NULL UNIQUE,
                     task_id TEXT,
                     session_id TEXT,
                     poll_cursor INTEGER NOT NULL DEFAULT 0 CHECK (poll_cursor >= 0),
                     last_observation TEXT,
                     provider_state TEXT,
                     state_class TEXT NOT NULL CHECK (state_class IN
                         ('active','waiting_input','terminal_ok','terminal_fail','terminal_cancel','unknown')),
                     orphan INTEGER NOT NULL DEFAULT 0 CHECK (orphan IN (0,1)),
                     orphan_reason TEXT,
                     terminal_id TEXT,
                     next_poll_at_ms INTEGER NOT NULL,
                     result_branch TEXT,
                     result_oid TEXT,
                     created_at_ms INTEGER NOT NULL,
                     updated_at_ms INTEGER NOT NULL,
                     UNIQUE (swarm_task_id,rev,gen,attempt_id),
                     FOREIGN KEY (op_id) REFERENCES task_runtime_intents(op_id)
                 ) WITHOUT ROWID;
CREATE INDEX task_remote_runtime_due ON task_remote_runtimes(next_poll_at_ms,op_id)
                     WHERE terminal_id IS NULL OR (state_class='terminal_ok' AND result_oid IS NULL AND orphan=0);
CREATE INDEX task_remote_runtime_attempt ON task_remote_runtimes(swarm_task_id,gen,attempt_id,rev DESC);
CREATE TABLE task_stop_callbacks (
                     runtime_id TEXT NOT NULL,
                     callback_id TEXT NOT NULL,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     attempt_id TEXT NOT NULL REFERENCES task_attempts(attempt_id),
                     rev INTEGER NOT NULL,
                     gen INTEGER NOT NULL,
                     turn_id TEXT NOT NULL,
                     deadline_ms INTEGER NOT NULL,
                     digest BLOB NOT NULL,
                     snapshot TEXT CHECK (snapshot IS NULL OR json_valid(snapshot)),
                     decision TEXT NOT NULL CHECK (json_valid(decision)),
                     event_seq INTEGER NOT NULL UNIQUE,
                     PRIMARY KEY (runtime_id, callback_id)
                 ) WITHOUT ROWID;
CREATE INDEX task_stop_callbacks_baseline
                     ON task_stop_callbacks(task_id,rev,gen,event_seq DESC)
                     WHERE snapshot IS NOT NULL;
CREATE TRIGGER accepted_definitions_object_insert BEFORE INSERT
                     ON accepted_definitions WHEN NEW.codec_version = 1
                     AND json_type(NEW.definition) != 'object'
                 BEGIN SELECT RAISE(ABORT,'new codec-1 definition must be a JSON object'); END;
CREATE TABLE task_adoption_receipts (
                     task_id TEXT NOT NULL,
                     gen INTEGER NOT NULL CHECK (gen > 0),
                     attempt_id TEXT NOT NULL UNIQUE,
                     adoption_id TEXT NOT NULL UNIQUE,
                     start_op_id TEXT NOT NULL UNIQUE,
                     request_digest BLOB NOT NULL,
                     native_scope TEXT NOT NULL,
                     native_ref TEXT NOT NULL,
                     project_id TEXT NOT NULL,
                     project_revision INTEGER NOT NULL CHECK (project_revision > 0),
                     project_checkout TEXT NOT NULL,
                     project_common_dir TEXT NOT NULL,
                     claim_input_json TEXT NOT NULL CHECK (json_valid(claim_input_json)),
                     state TEXT NOT NULL CHECK (state IN ('admitted','refused')),
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     PRIMARY KEY(task_id, gen, attempt_id),
                     UNIQUE(native_scope, native_ref),
                     FOREIGN KEY(task_id, gen, attempt_id)
                         REFERENCES task_attempts(task_id, gen, attempt_id) ON DELETE CASCADE
                 ) WITHOUT ROWID;
CREATE INDEX task_adoption_receipts_task_state
                     ON task_adoption_receipts(task_id, state);
CREATE TABLE event_compaction_coverage (
                 seq INTEGER PRIMARY KEY
             , kind TEXT);
CREATE UNIQUE INDEX events_task_plan_replay_reply ON events(
                 json_extract(data,'$.receipt.plan_pending_id'),
                 json_extract(data,'$.receipt.status'))
             WHERE kind='task.plan_replayed';
CREATE TABLE task_adoption_pending (
                     adoption_id TEXT NOT NULL PRIMARY KEY,
                     task_id TEXT NOT NULL,
                     request_digest BLOB NOT NULL,
                     native_scope TEXT NOT NULL,
                     native_ref TEXT NOT NULL,
                     project_id TEXT NOT NULL,
                     project_revision INTEGER NOT NULL CHECK (project_revision > 0),
                     project_checkout TEXT NOT NULL,
                     project_common_dir TEXT NOT NULL,
                     claim_input_json TEXT NOT NULL CHECK (json_valid(claim_input_json)),
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     UNIQUE(native_scope, native_ref),
                     FOREIGN KEY(task_id) REFERENCES tasks(id) ON DELETE CASCADE
                 ) WITHOUT ROWID;
CREATE INDEX task_adoption_pending_task
                     ON task_adoption_pending(task_id);
CREATE TABLE work_truth_cursor (
                     id INTEGER PRIMARY KEY,
                     agent INTEGER UNIQUE REFERENCES agents(id) ON DELETE CASCADE,
                     seq INTEGER NOT NULL,
                     legacy_readback_through INTEGER,
                     CHECK((id=1 AND agent IS NULL) OR (agent IS NOT NULL AND id=-agent))
                 );
CREATE INDEX messages_task_inbox ON messages(recipient_task,recipient_attempt,recipient_rev,read_at,id)
                   WHERE recipient=-1;
CREATE TABLE workspaces (
                 id TEXT PRIMARY KEY NOT NULL,
                 agent INTEGER UNIQUE REFERENCES agents(id),
                 target_generation INTEGER NOT NULL CHECK(target_generation >= 0),
                 start_command_id TEXT REFERENCES commands(id),
                 project TEXT NOT NULL, repo_path TEXT NOT NULL, repo_common_dir TEXT NOT NULL,
                 requested_branch TEXT NOT NULL, base_ref TEXT, base_oid TEXT NOT NULL,
                 worktree_path TEXT NOT NULL, frozen_setup TEXT NOT NULL,
                 phase TEXT NOT NULL CHECK(phase IN ('creating','setup_ready','setup_running','ready','unknown','failed','removing','removed')),
                 setup_index INTEGER NOT NULL DEFAULT 0 CHECK(setup_index >= 0),
                 outcome TEXT, updated_at INTEGER NOT NULL, original_preparation TEXT,
                 branch_reservation INTEGER NOT NULL DEFAULT 1 CHECK(branch_reservation IN (0,1)),
                 process_json TEXT CHECK(process_json IS NULL OR json_valid(process_json)),
                 archive_oid TEXT,
                 CHECK ((agent IS NOT NULL AND target_generation>0 AND start_command_id IS NOT NULL)
                     OR (agent IS NULL AND start_command_id IS NULL AND id LIKE 'task:%'
                         AND phase IN ('creating','ready','unknown','removed')))
             );
CREATE INDEX workspaces_git_repo ON workspaces(repo_common_dir);
CREATE INDEX workspaces_start_command ON workspaces(start_command_id);
CREATE UNIQUE INDEX workspaces_agent_path ON workspaces(worktree_path) WHERE agent IS NOT NULL;
CREATE UNIQUE INDEX workspaces_live_path ON workspaces(worktree_path) WHERE phase<>'removed';
CREATE UNIQUE INDEX workspaces_live_branch_reservation
                 ON workspaces(repo_common_dir, requested_branch)
                 WHERE phase <> 'removed' AND branch_reservation = 1;
CREATE VIEW task_workspace_readback AS
                 SELECT id, json_object('project',project,'repo_path',repo_path,
                     'repo_common_dir',repo_common_dir,'requested_branch',requested_branch,
                     'base_ref',base_ref,'base_oid',base_oid,'worktree_path',worktree_path,
                     'frozen_setup',json(frozen_setup),'handoff',json_extract(outcome,'$.handoff'),
                     'worktree_identity',json_extract(outcome,'$.worktree_identity')) AS workspace_json,
                     phase='ready' AS workspace_ready,
                     CASE phase WHEN 'creating' THEN 'reserved' ELSE phase END AS workspace_state,
                     process_json AS workspace_process_json,archive_oid AS workspace_archive_oid
                 FROM workspaces WHERE agent IS NULL;
CREATE VIEW task_custody_with_workspace AS
                 SELECT c.*,w.workspace_json,coalesce(w.workspace_ready,0) AS workspace_ready,
                        coalesce(w.workspace_state,'not_reserved') AS workspace_state,
                        w.workspace_process_json,w.workspace_archive_oid
                 FROM task_attempt_custody c LEFT JOIN task_workspace_readback w ON w.id=c.workspace_id;
CREATE VIEW organization_membership_source AS
             SELECT a.id AS agent, {group} AS project
             FROM agents a LEFT JOIN chat_organization o ON o.agent = a.id;
CREATE TRIGGER organization_workspace_insert AFTER INSERT ON workspaces WHEN NEW.agent IS NOT NULL
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE agent IN (
             WITH changed(id) AS MATERIALIZED (SELECT NEW.agent UNION SELECT id FROM agents WHERE workspace = NEW.worktree_path)
             SELECT id FROM changed
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.parent = c.id
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.root = c.id
         )
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_workspace_update
             AFTER UPDATE OF agent, worktree_path, repo_common_dir ON workspaces
             WHEN OLD.agent IS NOT NEW.agent OR OLD.worktree_path IS NOT NEW.worktree_path
               OR OLD.repo_common_dir IS NOT NEW.repo_common_dir
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE agent IN (
             WITH changed(id) AS MATERIALIZED (SELECT OLD.agent UNION SELECT NEW.agent
         UNION SELECT id FROM agents WHERE workspace IN (OLD.worktree_path, NEW.worktree_path))
             SELECT id FROM changed
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.parent = c.id
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.root = c.id
         )
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE TRIGGER organization_workspace_delete AFTER DELETE ON workspaces
             BEGIN INSERT INTO organization_membership(agent, project)
         SELECT agent, project FROM organization_membership_source WHERE agent IN (
             WITH changed(id) AS MATERIALIZED (SELECT OLD.agent UNION SELECT id FROM agents WHERE workspace = OLD.worktree_path)
             SELECT id FROM changed
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.parent = c.id
             UNION SELECT a.id FROM changed c CROSS JOIN agents a ON a.root = c.id
         )
         ON CONFLICT(agent) DO UPDATE SET project = excluded.project
         WHERE organization_membership.project IS NOT excluded.project; END;
CREATE INDEX tasks_publication_held ON tasks(id)
                WHERE status='held' AND held_reason GLOB 'integration_*';
CREATE INDEX writes_pending_effect ON writes(effect_id) WHERE settled_at IS NULL;
CREATE INDEX messages_unread_effect ON messages(substr(delivery_id,1,instr(delivery_id,'/')-1))
                 WHERE read_at IS NULL;
CREATE TABLE owner_decision_batches (
                 id TEXT PRIMARY KEY REFERENCES writes(id) ON DELETE CASCADE
             ) WITHOUT ROWID;
CREATE TABLE "artifacts" (
                     id TEXT PRIMARY KEY,
                     agent INTEGER REFERENCES agents(id),
                     generation INTEGER NOT NULL,
                     path TEXT NOT NULL UNIQUE,
                     body TEXT NOT NULL,
                     seq INTEGER NOT NULL DEFAULT 0,
                     custody_namespace TEXT
                 , cleanup_rank INTEGER AS (
        CASE WHEN json_valid(body) THEN CASE json_extract(body,'$.kind')
            WHEN 'worktree' THEN 1
            WHEN 'branch' THEN 2
            WHEN 'native_session' THEN 2
            ELSE 0
        END END
     ) VIRTUAL, cleanup_state TEXT AS (
        CASE WHEN json_valid(body) THEN json_extract(body,'$.state') END
     ) VIRTUAL, cleanup_project TEXT AS (
        CASE WHEN json_valid(body) THEN json_extract(body,'$.project') END
     ) VIRTUAL, cleanup_created INTEGER AS (
        CASE WHEN json_valid(body) THEN json_extract(body,'$.created_at') END
     ) VIRTUAL, scratch TEXT CHECK (
                 CASE
                   WHEN scratch IS NULL THEN CASE WHEN json_valid(body) THEN
                     json_extract(body,'$.kind') NOT IN ('runtime_scratch','integration_scratch','reader_scratch')
                     ELSE 1 END
                   WHEN NOT json_valid(scratch) OR NOT json_valid(body) THEN 0
                   ELSE json_extract(scratch,'$.kind') IS json_extract(body,'$.kind')
                     AND json_extract(body,'$.id') IS id
                     AND json_extract(body,'$.path') IS path
                     AND json_extract(body,'$.generation') IS generation
                     AND COALESCE(json_extract(body,'$.state') IN
                         ('reserved','live','removing','retained','orphan','removed'),0)
                     AND CASE json_extract(scratch,'$.kind')
                         WHEN 'runtime_scratch' THEN json_type(scratch,'$.scope') IS 'object'
                            AND json_type(scratch,'$.start_op_id') IS 'text'
                         WHEN 'integration_scratch' THEN json_type(scratch,'$.command_id') IS 'text'
                            AND json_type(scratch,'$.scratch_id') IS 'text'
                         WHEN 'reader_scratch' THEN json_type(scratch,'$.reader_id') IS 'text'
                         ELSE 0 END
                 END
             ));
CREATE INDEX artifacts_owner ON artifacts(agent,generation);
CREATE INDEX artifacts_unknown_agent ON artifacts(agent)
                     WHERE json_valid(body) AND json_extract(body,'$.state')='unknown';
CREATE INDEX artifacts_ledger_state ON artifacts(json_extract(body,'$.state'))
                     WHERE json_valid(body);
CREATE INDEX artifacts_cleanup_listing ON artifacts(cleanup_rank,seq)
        WHERE cleanup_state IN ('registered','unknown');
CREATE INDEX artifacts_cleanup_project ON artifacts(cleanup_project,cleanup_rank,seq)
        WHERE cleanup_state IN ('registered','unknown');
CREATE INDEX artifacts_cleanup_older ON artifacts(cleanup_rank,cleanup_created,seq)
        WHERE cleanup_state IN ('registered','unknown');
CREATE INDEX artifacts_cleanup_project_older ON artifacts(cleanup_project,cleanup_rank,cleanup_created,seq)
        WHERE cleanup_state IN ('registered','unknown');
CREATE INDEX artifacts_seq ON artifacts(seq);
CREATE INDEX artifacts_cleanup_corrupt ON artifacts(seq)
        WHERE NOT json_valid(body);
CREATE INDEX artifacts_git_owner ON artifacts(json_extract(body,'$.task'),generation,json_extract(body,'$.reference'))
           WHERE agent IS NULL AND json_valid(body);
CREATE UNIQUE INDEX artifacts_scratch_active ON artifacts(scratch)
                 WHERE scratch IS NOT NULL AND cleanup_state <> 'removed';
CREATE TABLE "provider_holds" (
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
                 task_probe_op TEXT REFERENCES task_runtime_intents(op_id),
                 CHECK((state='held' AND probe_command IS NULL)
                    OR (state='probing' AND probe_command IS NOT NULL)),
                 CHECK(task_probe_op IS NULL OR
                    (task_only=1 AND state='held' AND next_probe_at IS NULL))
             );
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
CREATE TABLE task_blockers (
    task_id TEXT NOT NULL, gen INTEGER NOT NULL, attempt_id TEXT NOT NULL,
    reason TEXT NOT NULL, rev INTEGER NOT NULL, detail TEXT NOT NULL,
    PRIMARY KEY(attempt_id,reason),
    FOREIGN KEY(task_id,gen,attempt_id) REFERENCES task_attempts(task_id,gen,attempt_id) ON DELETE CASCADE
) WITHOUT ROWID;
CREATE TABLE generation_releases (
    agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    generation INTEGER NOT NULL, released_at INTEGER NOT NULL,
    exact INTEGER NOT NULL, restart_seq INTEGER,
    PRIMARY KEY(agent,generation)
) WITHOUT ROWID;
CREATE INDEX task_runtime_intents_first_start
             ON task_runtime_intents(task_id,gen,attempt_id,created_at,rev,op_id)
             WHERE kind='start';
CREATE INDEX artifacts_git_publication_registration
             ON artifacts(json_extract(body,'$.parked_project'))
             WHERE agent IS NULL AND json_valid(body) AND json_extract(body,'$.kind')='remote_branch'
               AND cleanup_state='retained' AND json_extract(body,'$.parked')='publication_registration';
CREATE INDEX artifacts_git_resource_deadline
             ON artifacts(agent,COALESCE(json_extract(body,'$.due_at'),0))
             WHERE agent IS NULL AND json_valid(body)
               AND cleanup_state IN ('planned','live','removing','retained')
               AND json_extract(body,'$.reference') IS NOT NULL
               AND json_extract(body,'$.parked') IS NULL;
CREATE INDEX background_process_wakes_prune
             ON background_process_wakes(settled_at,id)
             WHERE state IN ('delivered','expired','stale','cancelled','failed','unknown')
               AND settled_at IS NOT NULL;
CREATE INDEX task_instance_drained ON task_runtime_intents(task_id,gen,op_id)
             WHERE instance_drained=1;
CREATE TABLE project_owner_policy (
                 project TEXT NOT NULL,
                 decision_id TEXT NOT NULL,
                 revision INTEGER NOT NULL CHECK(revision > 0),
                 registration_revision INTEGER NOT NULL CHECK(registration_revision > 0),
                 recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms > 0),
                 document TEXT NOT NULL,
                 words TEXT NOT NULL,
                 PRIMARY KEY(project,decision_id,revision)
             ) WITHOUT ROWID;
CREATE TABLE "integration_steps" (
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
CREATE UNIQUE INDEX integration_steps_repo_open ON integration_steps(common_dir)
    WHERE kind<>'cleanup' AND state IN ('planned','sending','unknown')
      AND NOT (kind='push_main' AND state='planned' AND outcome IS 'gate_wait');
CREATE UNIQUE INDEX integration_steps_workspace_open
    ON integration_steps(json_extract(input,'$.scope.attempt_id'))
    WHERE kind='cleanup' AND state IN ('planned','sending','unknown');
CREATE INDEX integration_steps_task ON integration_steps(task_id,rev,gen,updated_at);
CREATE INDEX integration_steps_parked ON integration_steps(common_dir,updated_at,id)
    WHERE kind='push_main' AND state='planned' AND outcome='gate_wait';
CREATE TABLE task_paths (
                 repository TEXT NOT NULL,
                 path TEXT NOT NULL,
                 task_id TEXT NOT NULL REFERENCES tasks(id),
                 peer TEXT NOT NULL DEFAULT '',
                 PRIMARY KEY(repository,path,peer,task_id)
             ) WITHOUT ROWID;
CREATE INDEX events_task_budget_charged
             ON events(json_extract(data,'$.scope.task'),json_extract(data,'$.scope.gen'),
               json_extract(data,'$.scope.attempt_id'))
             WHERE kind='task.budget_charged';
CREATE INDEX task_runtime_intents_task_scope
             ON task_runtime_intents(task_id,gen,attempt_id);
CREATE INDEX artifacts_removed ON artifacts(seq,id)
                WHERE cleanup_state='removed' AND json_extract(body,'$.kind')<>'native_session';
CREATE INDEX artifacts_git_wait
                 ON artifacts(json_extract(body,'$.op_id'),seq)
                 WHERE agent IS NULL AND json_valid(body) AND json_type(body,'$.wait')='object'
                   AND cleanup_state<>'removed';
CREATE INDEX pending_cleanup_applies ON writes(method,id) WHERE method='cleanup.apply' AND CASE WHEN json_valid(result)
            THEN instr(json_extract(result,'$.items'),'"outcome":"unknown"')>0
              OR instr(result,'\u00')>0
            ELSE 1 END;
CREATE INDEX queued_launch_scope
     ON writes(json_extract(result,'$.reason.scope'), id) WHERE method IN ('launch.enqueue','command.submit.launch')
         AND json_extract(result,'$.state')='queued';
CREATE INDEX commands_boot_admissions ON commands(created_at)
                 WHERE state IN ('accepted','queued') OR (state = 'dispatched' AND verb IN ('notify', 'emit') AND target IS NULL AND generation IS NULL);
CREATE INDEX pending_var_writes ON writes(method)
                 WHERE method='var.set.pending';
CREATE INDEX commands_noncanonical_id ON commands(upper(id))
                 WHERE length(id)=26 AND id<>upper(id);
CREATE INDEX writes_noncanonical_id ON writes(upper(id))
                 WHERE length(id)=26 AND id<>upper(id);
CREATE INDEX task_admissions_noncanonical_id
                 ON task_admissions(upper(id)) WHERE length(id)=26 AND id<>upper(id);
CREATE INDEX check_runs_clean_scan
                 ON check_runs(subject_key,finished_at DESC,id DESC)
                 WHERE check_id='secret_scan' AND status='passed';

-- Rollback to 2acf2671 requires the complete receipt prefix, not just its maximum.
WITH RECURSIVE receipts(v) AS (
    VALUES(1) UNION ALL SELECT v+1 FROM receipts WHERE v<238
)
INSERT INTO schema_migrations(version) SELECT v FROM receipts WHERE v NOT IN (90,93,177);
INSERT INTO rule_history_coverage(singleton,pruned_through) VALUES(1,0);
INSERT INTO turn_insertion_sequence(singleton,last_seq) VALUES(1,0);
INSERT INTO context_notes_cursor(id,seq) VALUES(1,0);
INSERT INTO mail_notice_revision(singleton,revision) VALUES(1,0);
INSERT INTO external_call_id_policy(singleton,expired_through_ms) VALUES(1,0);
INSERT INTO work_truth_cursor(id,seq,legacy_readback_through) VALUES(1,0,0);

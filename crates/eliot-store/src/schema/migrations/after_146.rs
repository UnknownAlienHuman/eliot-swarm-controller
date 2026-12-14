use super::*;

impl Store {
    pub(super) fn migrate_after_146(&mut self, current: i64) -> Result<()> {
        for (version, sql) in [
            (
                SWITCH_CHILD_ID_RESERVATIONS_VERSION,
                "CREATE TABLE switch_child_id_reservations (
                     id TEXT PRIMARY KEY NOT NULL,
                     switch_command TEXT NOT NULL REFERENCES commands(id) ON DELETE CASCADE,
                     kind TEXT NOT NULL CHECK(kind IN ('launch','handoff'))
                 ) WITHOUT ROWID;
                 INSERT INTO switch_child_id_reservations(id,switch_command,kind)
                   SELECT json_extract(c.outcome,'$.launch_command'),c.id,'launch'
                   FROM commands c
                   WHERE c.method='swarm.switch' AND c.verb='switch'
                     AND c.state IN ('accepted','queued','dispatched','unknown')
                     AND json_valid(c.outcome)
                     AND json_type(c.outcome,'$.launch_command')='text'
                     AND NOT EXISTS (SELECT 1 FROM commands b WHERE b.id=json_extract(c.outcome,'$.launch_command'))
                     AND NOT EXISTS (SELECT 1 FROM writes b WHERE b.id=json_extract(c.outcome,'$.launch_command'))
                     AND NOT EXISTS (SELECT 1 FROM completion_digests b WHERE b.id=json_extract(c.outcome,'$.launch_command'))
                   ON CONFLICT(id) DO NOTHING;
                 INSERT INTO switch_child_id_reservations(id,switch_command,kind)
                   SELECT json_extract(c.outcome,'$.handoff_command'),c.id,'handoff'
                   FROM commands c
                   WHERE c.method='swarm.switch' AND c.verb='switch'
                     AND c.state IN ('accepted','queued','dispatched','unknown')
                     AND json_valid(c.outcome)
                     AND json_type(c.outcome,'$.handoff_command')='text'
                     AND NOT EXISTS (SELECT 1 FROM commands b WHERE b.id=json_extract(c.outcome,'$.handoff_command'))
                     AND NOT EXISTS (SELECT 1 FROM writes b WHERE b.id=json_extract(c.outcome,'$.handoff_command'))
                     AND NOT EXISTS (SELECT 1 FROM completion_digests b WHERE b.id=json_extract(c.outcome,'$.handoff_command'))
                   ON CONFLICT(id) DO NOTHING;
                 CREATE TRIGGER switch_child_id_commands BEFORE INSERT ON commands
                   WHEN EXISTS(SELECT 1 FROM switch_child_id_reservations WHERE id=NEW.id)
                   BEGIN SELECT RAISE(ABORT,'switch_child_id_reserved'); END;
                 CREATE TRIGGER switch_child_id_writes BEFORE INSERT ON writes
                   WHEN EXISTS(SELECT 1 FROM switch_child_id_reservations WHERE id=NEW.id)
                   BEGIN SELECT RAISE(ABORT,'switch_child_id_reserved'); END;
                 CREATE TRIGGER switch_child_id_digests BEFORE INSERT ON completion_digests
                   WHEN EXISTS(SELECT 1 FROM switch_child_id_reservations WHERE id=NEW.id)
                   BEGIN SELECT RAISE(ABORT,'switch_child_id_reserved'); END;",
            ),
            (
                WITHHELD_FRESH_SESSION_VERSION,
                "ALTER TABLE automatic_handoff_budgets ADD COLUMN withheld_fresh_session_at INTEGER;",
            ),
            (
                ORGANIZATION_KEY_INDEX_VERSION,
                &organization::registration_key_indexes(),
            ),
            (
                ORGANIZATION_MEMBERSHIP_INDEX_VERSION,
                &organization::membership_index_migration(),
            ),
            (
                PROJECT_CHECK_OBLIGATIONS_VERSION,
                "CREATE TABLE project_check_obligations (
                     completion_seq INTEGER PRIMARY KEY REFERENCES events(seq) ON DELETE CASCADE,
                     agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                     generation INTEGER NOT NULL,
                     turn_id TEXT NOT NULL,
                     fingerprint TEXT NOT NULL,
                     state TEXT NOT NULL CHECK(state IN ('not_started','checker_started','settled')),
                     outcome TEXT CHECK(outcome IS NULL OR outcome IN ('passed','refused','unknown','stale')),
                     created_at INTEGER NOT NULL,
                     settled_at INTEGER,
                     UNIQUE(agent,generation,completion_seq)
                 ) WITHOUT ROWID;
                 CREATE INDEX project_check_obligations_pending
                   ON project_check_obligations(completion_seq)
                   WHERE state='not_started';",
            ),
            (
                ASSIGNMENT_USAGE_VERSION,
                "ALTER TABLE commands ADD COLUMN assignment_usage TEXT;
                 ALTER TABLE turns ADD COLUMN assignment_usage TEXT;
                 CREATE INDEX turns_assignment_usage ON turns (
                     json_extract(assignment_usage, '$.project'),
                     json_extract(assignment_usage, '$.epoch'), insertion_seq
                 ) WHERE assignment_usage IS NOT NULL;
                 CREATE INDEX turns_unattributed_usage ON turns(agent, insertion_seq)
                     WHERE assignment_usage IS NULL;",
            ),
            (
                REMOTE_MANAGERS_VERSION,
                "ALTER TABLE project_assignments ADD COLUMN remote_manager TEXT;
                 ALTER TABLE project_assignments ADD COLUMN remote_anchor INTEGER REFERENCES agents(id);
                 ALTER TABLE project_assignments ADD COLUMN remote_anchor_generation INTEGER;",
            ),
            (
                AUTONOMY_OUTCOMES_VERSION,
                autonomy::OUTCOME_INDEXES,
            ),
            (
                CLEANUP_PATH_CUSTODY_VERSION,
                "ALTER TABLE artifacts ADD COLUMN custody_namespace TEXT;",
            ),
            (
                ORGANIZATION_CONTENT_SOURCE_VERSION,
                "ALTER TABLE chat_organization ADD COLUMN content_source TEXT;",
            ),
            (
                HANDOFF_READ_INDEX_VERSION,
                "CREATE INDEX events_handoff_generation ON events(agent, generation, seq)
                 WHERE kind IN ('handoff.queued', 'handoff.settled', 'handoff.waiting');",
            ),
            (
                DIAGNOSE_READ_INDEX_VERSION,
                "CREATE INDEX events_diagnose_stopped ON events(agent, generation, seq)
                 WHERE kind = 'agent.stopped';
                 CREATE INDEX events_diagnose_resume_blocked ON events(agent, generation, seq)
                 WHERE kind = 'agent.restart_resume_blocked';
                 CREATE INDEX events_diagnose_failover ON events(agent, generation, seq)
                 WHERE kind IN ('provider.failover_queued', 'provider.failover_settled');",
            ),
            (
                FIRST_OWNER_MESSAGE_VERSION,
                &format!(
                    "ALTER TABLE commands ADD COLUMN children_pruned INTEGER NOT NULL DEFAULT 0;
                     ALTER TABLE agents ADD COLUMN first_owner_command TEXT
                    REFERENCES commands(id) ON DELETE SET NULL;
                 UPDATE agents AS a SET first_owner_command = (
                     SELECT c.id FROM commands c INDEXED BY commands_target
                     WHERE c.target = a.id AND {}
                     ORDER BY c.created_at, c.rowid LIMIT 1
                 ) WHERE a.parent IS NULL OR a.chat = 1;
                 CREATE INDEX agents_first_owner_command ON agents(first_owner_command)
                     WHERE first_owner_command IS NOT NULL;",
                    admission::FIRST_OWNER_MESSAGE_PREDICATE
                ),
            ),
            // Preserve the legacy Goal index for older readers.
            (
                OWNER_INBOX_GOAL_STATUS_VERSION,
                "CREATE INDEX owner_inbox_goal_status ON goals(agent, mode, generation, revision)
                     WHERE json_extract(state,'$.status') IN ('active','blocked')
                        OR (json_extract(state,'$.status') = 'paused'
                            AND json_extract(state,'$.paused_reason') = 'unsuccessful_turn_deferral_limit');",
            ),
            (
                EVENT_PRUNE_COVERAGE_VERSION,
                &format!(
                    "CREATE TABLE event_prune_coverage (
                         agent INTEGER NOT NULL,
                         kind TEXT NOT NULL,
                         source TEXT NOT NULL,
                         var_scope TEXT NOT NULL,
                         seq INTEGER NOT NULL CHECK (seq > 0),
                         legacy_agent_hi INTEGER NOT NULL DEFAULT 0,
                         PRIMARY KEY (agent, kind, source, var_scope)
                     ) WITHOUT ROWID;
                     INSERT INTO event_prune_coverage
                     SELECT 0, '', '', '', pruned_through,
                         COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'agents'), 0)
                     FROM rule_history_coverage
                     WHERE singleton = 1 AND pruned_through > 0
                     UNION ALL
                     SELECT id, '', '', '', floor, 0 FROM ({legacy_agents}) WHERE floor > 0;",
                    legacy_agents = event_coverage::LEGACY_AGENT_EVENT_FLOORS,
                ),
            ),
            (
                ACCEPTED_DEFINITIONS_VERSION,
                "CREATE TABLE accepted_definitions (
                     kind TEXT NOT NULL CHECK (kind IN ('routes', 'workflow')),
                     revision INTEGER NOT NULL CHECK (revision > 0),
                     definition TEXT NOT NULL CHECK (json_valid(definition)),
                     PRIMARY KEY (kind, revision)
                 ) WITHOUT ROWID;
                 ALTER TABLE provider_holds ADD COLUMN mapped_scope TEXT;
                 CREATE INDEX provider_holds_mapped_scope ON provider_holds(mapped_scope)
                     WHERE mapped_scope IS NOT NULL;
                 ALTER TABLE agents ADD COLUMN routing_account TEXT;
                 CREATE INDEX agents_routing_account ON agents(routing_account)
                     WHERE routing_account IS NOT NULL;",
            ),
            (
                TASK_DEFINITIONS_VERSION,
                "CREATE TABLE tasks (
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
                     wall_left_min INTEGER NOT NULL CHECK (wall_left_min >= 0),
                     usd_left REAL,
                     counters TEXT NOT NULL,
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL
                 ) WITHOUT ROWID;
                 CREATE TABLE task_admissions (
                     id TEXT PRIMARY KEY,
                     principal TEXT NOT NULL,
                     method TEXT NOT NULL,
                     digest BLOB NOT NULL,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     receipt TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 ) WITHOUT ROWID;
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
                     WHERE blocked_reason IS NOT NULL AND notice_applied = 0;",
            ),
            (
                ROUTE_QUALIFICATION_VERSION,
                "CREATE TABLE route_qualifications (
                     request_id TEXT NOT NULL UNIQUE,
                     route_id TEXT NOT NULL,
                     task_id TEXT,
                     target TEXT NOT NULL CHECK (json_valid(target)),
                     result TEXT CHECK (json_valid(result))
                 );
                 CREATE INDEX route_qualifications_latest ON route_qualifications(route_id)
                     WHERE result IS NOT NULL;",
            ),
            (
                TASK_EXECUTION_VERSION,
                "ALTER TABLE tasks ADD COLUMN project_id TEXT NOT NULL DEFAULT '';
                 ALTER TABLE tasks ADD COLUMN current_attempt_id TEXT;
                 CREATE TABLE task_attempts (
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     gen INTEGER NOT NULL CHECK (gen > 0),
                     attempt_id TEXT NOT NULL UNIQUE,
                     authorized_rev INTEGER NOT NULL CHECK (authorized_rev > 0),
                     role TEXT NOT NULL,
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
                     PRIMARY KEY(task_id, gen, attempt_id)
                 ) WITHOUT ROWID;
                 CREATE INDEX task_attempts_account_occupied ON task_attempts(
                     json_extract(route_binding_json,'$.account_id'), status)
                   WHERE status IN ('starting','running','stopping','lost');
                 CREATE TABLE task_attempt_custody (
                     task_id TEXT NOT NULL,
                     gen INTEGER NOT NULL,
                     attempt_id TEXT NOT NULL UNIQUE,
                     custody_namespace TEXT NOT NULL,
                     workspace_json TEXT CHECK (workspace_json IS NULL OR json_valid(workspace_json)),
                     workspace_ready INTEGER NOT NULL DEFAULT 0 CHECK (workspace_ready IN (0, 1)),
                     workspace_state TEXT NOT NULL DEFAULT 'not_reserved' CHECK
                         (workspace_state IN ('not_reserved','reserved','ready','unknown','removed')),
                     workspace_process_json TEXT CHECK (workspace_process_json IS NULL OR json_valid(workspace_process_json)),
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
                     workspace_archive_oid TEXT,
                     claim_deadline_rearmed INTEGER NOT NULL DEFAULT 0 CHECK (claim_deadline_rearmed IN (0, 1)),
                     updated_at INTEGER NOT NULL,
                     PRIMARY KEY(task_id, gen, attempt_id),
                     FOREIGN KEY(task_id, gen, attempt_id) REFERENCES task_attempts(task_id, gen, attempt_id)
                 ) WITHOUT ROWID;
                 CREATE TABLE task_runtime_intents (
                     op_id TEXT PRIMARY KEY,
                     task_id TEXT NOT NULL,
                     rev INTEGER NOT NULL CHECK (rev > 0),
                     gen INTEGER NOT NULL CHECK (gen > 0),
                     attempt_id TEXT NOT NULL,
                     kind TEXT NOT NULL CHECK (kind IN ('start','stop','readback')),
                     reason TEXT,
                     state TEXT NOT NULL CHECK (state IN
                         ('planned','sending','unknown','applied','refused','confirmed_absent','superseded')),
                     scope_json TEXT NOT NULL CHECK (json_valid(scope_json)),
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     FOREIGN KEY(task_id, gen, attempt_id) REFERENCES task_attempts(task_id, gen, attempt_id)
                 ) WITHOUT ROWID;
                 CREATE INDEX task_runtime_intents_pending ON task_runtime_intents(state, task_id, gen)
                   WHERE state IN ('planned','sending','unknown');
                 CREATE INDEX task_admissions_claim_latest ON task_admissions(task_id,created_at DESC,id DESC)
                   WHERE method='task.claim';",
            ),
            (
                TASK_RUNTIME_INTENT_KIND_VERSION,
                "CREATE TABLE task_runtime_intents_new (
                     op_id TEXT PRIMARY KEY,
                     task_id TEXT NOT NULL,
                     rev INTEGER NOT NULL CHECK (rev > 0),
                     gen INTEGER NOT NULL CHECK (gen > 0),
                     attempt_id TEXT NOT NULL,
                     kind TEXT NOT NULL CHECK (kind IN ('start','stop','readback','revision_changed')),
                     reason TEXT,
                     state TEXT NOT NULL CHECK (state IN
                         ('planned','sending','unknown','applied','refused','confirmed_absent','superseded')),
                     scope_json TEXT NOT NULL CHECK (json_valid(scope_json)),
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     FOREIGN KEY(task_id, gen, attempt_id) REFERENCES task_attempts(task_id, gen, attempt_id)
                 ) WITHOUT ROWID;
                 INSERT INTO task_runtime_intents_new
                   (op_id,task_id,rev,gen,attempt_id,kind,reason,state,scope_json,created_at,updated_at)
                 SELECT op_id,task_id,rev,gen,attempt_id,kind,reason,state,scope_json,created_at,updated_at
                 FROM task_runtime_intents;
                 DROP TABLE task_runtime_intents;
                 ALTER TABLE task_runtime_intents_new RENAME TO task_runtime_intents;
                 CREATE INDEX task_runtime_intents_pending ON task_runtime_intents(state, task_id, gen)
                   WHERE state IN ('planned','sending','unknown');",
            ),
            (
                TASK_CONTROL_LOG_VERSION,
                "ALTER TABLE task_admissions ADD COLUMN control_seq INTEGER;
                 ALTER TABLE task_admissions ADD COLUMN control_hash TEXT;
                 ALTER TABLE task_admissions ADD COLUMN control_record TEXT;
                 CREATE UNIQUE INDEX task_admissions_control_seq ON task_admissions(control_seq)
                     WHERE control_seq IS NOT NULL;
                 CREATE INDEX task_admissions_control_pending ON task_admissions(control_seq)
                     WHERE control_record IS NOT NULL;",
            ),
            (
                TASK_RUNTIME_SOURCE_FACTS_VERSION,
                "ALTER TABLE task_runtime_intents ADD COLUMN credential_digest TEXT;
                 ALTER TABLE task_runtime_intents ADD COLUMN source_state TEXT NOT NULL DEFAULT 'closed'
                     CHECK (source_state IN ('open','closed'));
                 ALTER TABLE task_runtime_intents ADD COLUMN source_cursor TEXT;
                 ALTER TABLE task_runtime_intents ADD COLUMN source_last_batch_id TEXT;
                 ALTER TABLE task_runtime_intents ADD COLUMN source_last_batch_digest BLOB
                     CHECK (source_last_batch_digest IS NULL OR length(source_last_batch_digest) = 32);
                 ALTER TABLE task_runtime_intents ADD COLUMN source_last_batch_first_seq INTEGER;
                 ALTER TABLE task_runtime_intents ADD COLUMN source_last_batch_last_seq INTEGER;
                 ALTER TABLE task_runtime_intents ADD COLUMN source_runtime_id TEXT;
                 CREATE UNIQUE INDEX task_runtime_intents_credential_digest
                     ON task_runtime_intents(credential_digest)
                     WHERE credential_digest IS NOT NULL;
                 CREATE UNIQUE INDEX task_runtime_intents_active_credential
                     ON task_runtime_intents(task_id, gen, attempt_id)
                     WHERE credential_digest IS NOT NULL;
                 ALTER TABLE events ADD COLUMN task_id TEXT;
                 ALTER TABLE events ADD COLUMN task_rev INTEGER;
                 ALTER TABLE events ADD COLUMN task_gen INTEGER;
                 ALTER TABLE events ADD COLUMN attempt_id TEXT;
                 ALTER TABLE events ADD COLUMN runtime_id TEXT;
                 ALTER TABLE events ADD COLUMN current INTEGER NOT NULL DEFAULT 1
                     CHECK (current IN (0,1));
                 CREATE UNIQUE INDEX events_task_runtime_native
                     ON events(task_id, task_gen, attempt_id, runtime_id, native_id)
                     WHERE task_id IS NOT NULL AND native_id IS NOT NULL;",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, Some(version))?;
            }
        }
        if current < TASK_PROVIDER_RECOVERY_VERSION {
            self.migrate_sql(
                "ALTER TABLE messages ADD COLUMN owner_wait_closed_at INTEGER;
                 CREATE UNIQUE INDEX messages_open_owner_wait ON messages(thread)
                     WHERE recipient=0 AND owner_wait_closed_at IS NULL;
                 CREATE TABLE provider_holds_new (
                     scope TEXT PRIMARY KEY CHECK(length(scope)>0),
                     kind TEXT NOT NULL CHECK(kind IN
                         ('rate_limit','quota','auth','model_removed','model_mismatch','breaker')),
                     retry_after INTEGER CHECK(retry_after IS NULL OR retry_after>=0),
                     probe_command TEXT REFERENCES commands(id),
                     state TEXT NOT NULL CHECK(state IN ('held','probing')),
                     updated_at INTEGER NOT NULL,
                     next_probe_at INTEGER CHECK(next_probe_at IS NULL OR next_probe_at>=0),
                     probe_attempts INTEGER NOT NULL DEFAULT 0 CHECK(probe_attempts>=0),
                     probe_profile TEXT CHECK(probe_profile IS NULL OR length(probe_profile)>0),
                     held_since INTEGER NOT NULL DEFAULT 0 CHECK(held_since>=0),
                     automatic_probes INTEGER NOT NULL DEFAULT 0 CHECK(automatic_probes BETWEEN 0 AND 6),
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
                 INSERT INTO provider_holds_new (
                     scope,kind,retry_after,probe_command,state,updated_at,next_probe_at,
                     probe_attempts,probe_profile,held_since,automatic_probes,
                     probe_outcome_unknown,attention_notified,source,mapped_scope
                 )
                 SELECT scope,kind,retry_after,probe_command,state,updated_at,next_probe_at,
                        probe_attempts,probe_profile,held_since,automatic_probes,
                        probe_outcome_unknown,attention_notified,source,mapped_scope
                 FROM provider_holds;
                 DROP TABLE provider_holds;
                 ALTER TABLE provider_holds_new RENAME TO provider_holds;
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
                 ALTER TABLE tasks ADD COLUMN provider_wait_scope TEXT;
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
                 ) WITHOUT ROWID;",
                Some(TASK_PROVIDER_RECOVERY_VERSION),
            )?;
        }
        for (version, sql) in [
            (
                TASK_BUDGET_VERSION,
                "ALTER TABLE tasks RENAME COLUMN wall_left_min TO wall_left_ms;
                 UPDATE tasks SET wall_left_ms=MIN(wall_left_ms,153722867280912)*60000;
                 ALTER TABLE task_runtime_intents ADD COLUMN budget_wall_ms INTEGER;
                 ALTER TABLE task_runtime_intents ADD COLUMN budget_terminal_seq INTEGER;
                 ALTER TABLE task_runtime_intents ADD COLUMN budget_unknown_usd INTEGER NOT NULL DEFAULT 0;",
            ),
            (
                TASK_CHECK_RUNS_VERSION,
                "ALTER TABLE tasks ADD COLUMN done_seq INTEGER NOT NULL DEFAULT 0;
                 ALTER TABLE tasks ADD COLUMN result TEXT CHECK (result IS NULL OR json_valid(result));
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
                     finished_at INTEGER,
                     UNIQUE(task_id,rev,gen,subject_key,check_id,attempt_n),
                     FOREIGN KEY(task_id,gen,attempt_id) REFERENCES task_attempts(task_id,gen,attempt_id)
                 ) WITHOUT ROWID;
                 CREATE INDEX check_runs_pending ON check_runs(task_id, status)
                     WHERE status IN ('queued','running');",
            ),
            (
                TASK_COUNTER_OBSERVATIONS_AND_ANALYSIS_VERSION,
                "ALTER TABLE task_attempts ADD COLUMN independence TEXT CHECK (
                     independence IN ('other_family','other_model','same_model'));
                 ALTER TABLE check_runs ADD COLUMN detector_fingerprint TEXT;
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
                 ) WITHOUT ROWID;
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
                   WHERE closed_at IS NULL;",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, Some(version))?;
            }
        }
        if current < TASK_AUXILIARY_GENERATION_VERSION {
            self.migrate_task_auxiliary_generation()?;
        }
        for (version, sql) in [
            (
                TASK_INTEGRATION_STEPS_VERSION,
                "ALTER TABLE tasks ADD COLUMN merged_oid TEXT;
                 CREATE TABLE integration_steps (
                     id TEXT PRIMARY KEY,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     rev INTEGER NOT NULL,
                     gen INTEGER NOT NULL,
                     common_dir TEXT NOT NULL,
                     kind TEXT NOT NULL CHECK(kind IN ('squash','push_main')),
                     state TEXT NOT NULL CHECK(state IN ('planned','sending','unknown','done','failed')),
                     input TEXT NOT NULL CHECK(json_valid(input)),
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
                     WHERE state IN ('planned','sending','unknown');
                 CREATE INDEX integration_steps_task ON integration_steps(task_id,rev,gen,updated_at);",
            ),
            (
                TASK_INTEGRATION_REBUILD_VERSION,
                "CREATE TABLE integration_steps_new (
                     id TEXT PRIMARY KEY,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     rev INTEGER NOT NULL,
                     gen INTEGER NOT NULL,
                     common_dir TEXT NOT NULL,
                     kind TEXT NOT NULL CHECK(kind IN ('merge_test','squash','push_main')),
                     state TEXT NOT NULL CHECK(state IN ('planned','sending','unknown','done','failed','cancelled')),
                     input TEXT NOT NULL CHECK(json_valid(input)),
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
                     WHERE state IN ('planned','sending','unknown');
                 CREATE INDEX integration_steps_task ON integration_steps(task_id,rev,gen,updated_at);",
            ),
            (
                TASK_FOLDER_ADMISSION_VERSION,
                "ALTER TABLE assignment_admissions ADD COLUMN task_id TEXT REFERENCES tasks(id);
                 CREATE UNIQUE INDEX assignment_admissions_task
                   ON assignment_admissions(task_id)
                   WHERE task_id IS NOT NULL;
                 ALTER TABLE assignment_legacy_floors ADD COLUMN task_cutover_at INTEGER;",
            ),
            (
                TASK_CHECK_RUN_RECEIPT_VERSION,
                "ALTER TABLE check_runs ADD COLUMN local_receipt TEXT
                     CHECK(local_receipt IS NULL OR json_valid(local_receipt));",
            ),
            (
                TASK_FORGE_PUBLICATION_VERSION,
                "CREATE TABLE integration_steps_new (
                     id TEXT PRIMARY KEY,
                     task_id TEXT NOT NULL REFERENCES tasks(id),
                     rev INTEGER NOT NULL,
                     gen INTEGER NOT NULL,
                     common_dir TEXT NOT NULL,
                     kind TEXT NOT NULL CHECK(kind IN
                         ('merge_test','squash','push_main','cleanup','push_branch','pr')),
                     state TEXT NOT NULL CHECK(state IN ('planned','sending','unknown','done','failed','cancelled')),
                     input TEXT NOT NULL CHECK(json_valid(input)
                         AND (kind<>'cleanup' OR json_type(input,'$.scope.attempt_id') IS 'text')),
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
                     WHERE kind<>'cleanup' AND state IN ('planned','sending','unknown');
                 CREATE UNIQUE INDEX integration_steps_workspace_open
                     ON integration_steps(json_extract(input,'$.scope.attempt_id'))
                     WHERE kind='cleanup' AND state IN ('planned','sending','unknown');
                 CREATE INDEX integration_steps_task ON integration_steps(task_id,rev,gen,updated_at);",
            ),
            // Forge migration 179 already creates the cleanup kind and both
            // partial indexes. Record the cleanup cutover without rebuilding the journal.
            (
                TASK_WORKSPACE_CLEANUP_VERSION,
                "",
            ),
            (
                TASK_EXTERNAL_CI_RECEIPT_VERSION,
                "ALTER TABLE check_runs ADD COLUMN ci_receipt TEXT
                     CHECK(ci_receipt IS NULL OR json_valid(ci_receipt));",
            ),
            (
                SCOPED_CONFIG_VERSION,
                "CREATE TABLE agent_config_scoped (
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
                 INSERT INTO agent_config_scoped
                     (agent,generation,revision,requested,effective,application,provenance,command_id,created_at)
                 SELECT agent,generation,revision,requested,effective,application,provenance,command_id,created_at
                 FROM agent_config;
                 DROP TABLE agent_config;
                 ALTER TABLE agent_config_scoped RENAME TO agent_config;
                 ALTER TABLE task_runtime_intents ADD COLUMN turn_config_revision INTEGER
                     CHECK(turn_config_revision >= 0);
                 ALTER TABLE task_detector_steers ADD COLUMN config_revision INTEGER
                     CHECK(config_revision >= 0);",
            ),
            (
                TRIGGERS_VERSION,
                "CREATE TABLE accepted_definitions_v183 (
                     kind TEXT NOT NULL CHECK (kind IN ('routes', 'workflow', 'triggers')),
                     revision INTEGER NOT NULL CHECK (revision > 0),
                     definition TEXT NOT NULL CHECK (json_valid(definition)),
                     PRIMARY KEY (kind, revision)
                 ) WITHOUT ROWID;
                 INSERT INTO accepted_definitions_v183 SELECT * FROM accepted_definitions;
                 DROP TABLE accepted_definitions;
                 ALTER TABLE accepted_definitions_v183 RENAME TO accepted_definitions;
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
                 ) WITHOUT ROWID;",
            ),
            (
                TASK_STOP_WIP_VERSION,
                "ALTER TABLE task_runtime_intents ADD COLUMN wip_json TEXT;",
            ),
            (
                REMOVE_RUNTIME_TIMERS_VERSION,
                "UPDATE accepted_definitions
                    SET definition=json_remove(definition,'$.limits.turn_max_min','$.limits.tool_max_min')
                    WHERE kind='workflow';
                 UPDATE accepted_definitions AS saved
                    SET definition=json_set(definition,'$.route', json((
                        SELECT json_group_array(json_remove(route.value,'$.turn_max_min')
                                                ORDER BY CAST(route.key AS INTEGER))
                        FROM json_each(saved.definition,'$.route') AS route
                    )))
                    WHERE kind='routes' AND json_type(definition,'$.route')='array'
                      AND NOT EXISTS (SELECT 1 FROM json_each(definition,'$.route') AS entry
                                      WHERE entry.type='text' AND NOT json_valid(entry.value));
                 UPDATE tasks SET counters=json_remove(counters,'$.silence','$.turn_deadlines','$.tool_deadlines');
                 CREATE INDEX events_task_turn_progress ON events(task_id,task_gen,attempt_id,runtime_id,seq DESC)
                    WHERE task_id IS NOT NULL AND family IN ('turn','message','tool','request');",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, Some(version))?;
            }
        }
        if current < EXTENSION_CONFIG_VERSION {
            self.migrate_sql(
                "CREATE TABLE accepted_definitions_v186 (
                     kind TEXT NOT NULL CHECK (kind IN ('routes', 'workflow', 'triggers', 'config')),
                     revision INTEGER NOT NULL CHECK (revision > 0),
                     definition TEXT NOT NULL CHECK (json_valid(definition)),
                     PRIMARY KEY (kind, revision)
                 ) WITHOUT ROWID;
                 INSERT INTO accepted_definitions_v186 SELECT * FROM accepted_definitions;
                 DROP TABLE accepted_definitions;
                 ALTER TABLE accepted_definitions_v186 RENAME TO accepted_definitions;",
                Some(EXTENSION_CONFIG_VERSION),
            )?;
        }
        if current < EXTERNAL_CALL_ID_RETENTION_VERSION {
            let has_legacy_history = i64::from(current > 0);
            self.migrate_sql(
                &format!(
                    "CREATE TABLE external_call_id_policy (
                     singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                     expired_through_ms INTEGER NOT NULL
                 );
                 INSERT INTO external_call_id_policy(singleton, expired_through_ms)
                 VALUES (1, CASE WHEN {has_legacy_history} = 1
                            THEN CAST(unixepoch('subsec') * 1000 AS INTEGER) - {RETRY_WINDOW_MS}
                            ELSE 0 END);"
                ),
                Some(EXTERNAL_CALL_ID_RETENTION_VERSION),
            )?;
        }
        for (version, sql) in [
            (
                TASK_REMOTE_RUNTIME_VERSION,
                "CREATE TABLE task_remote_runtimes (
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
                     credential_locator TEXT NOT NULL,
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
                 CREATE INDEX task_remote_runtime_attempt ON task_remote_runtimes(swarm_task_id,gen,attempt_id,rev DESC);",
            ),
            (
                TASK_REMOTE_FORGE_BINDING_VERSION,
                "ALTER TABLE task_remote_runtimes
                     RENAME COLUMN credential_locator TO forge_binding;
                 UPDATE task_remote_runtimes
                 SET forge_binding = 'legacy-credential-ref:' || forge_binding;",
            ),
            (
                TASK_STOP_CALLBACKS_VERSION,
                "CREATE TABLE task_stop_callbacks (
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
                     WHERE snapshot IS NOT NULL;",
            ),
            (
                DEFINITION_CODEC_VERSION,
                "ALTER TABLE accepted_definitions ADD COLUMN codec_version INTEGER NOT NULL
                     DEFAULT 0 CHECK (codec_version >= 0);",
            ),
            // The original migration 185 stored the route array as JSON text.
            (
                REPAIR_STRINGIFIED_ROUTES_VERSION,
                "UPDATE accepted_definitions
                    SET definition=json_set(definition,'$.route',json(json_extract(definition,'$.route')))
                    WHERE kind='routes' AND json_type(definition,'$.route')='text'
                      AND CASE WHEN json_valid(json_extract(definition,'$.route'))
                          THEN json_type(json_extract(definition,'$.route'))='array'
                          ELSE 0 END;",
            ),
            // Retain immutable usage and admission history. The existing
            // launch recovery retires a parked writer only after its custody
            // settles, then ordinary claim rechecks the Task and its route.
            (
                TASK_COUNTER_BUDGET_REMOVAL_VERSION,
                "CREATE TABLE provider_holds_new (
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
                     automatic_probes INTEGER NOT NULL DEFAULT 0 CHECK(automatic_probes BETWEEN 0 AND 6),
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
                 INSERT INTO provider_holds_new (
                     scope,kind,retry_after,probe_command,state,updated_at,next_probe_at,
                     probe_attempts,probe_profile,held_since,automatic_probes,
                     probe_outcome_unknown,attention_notified,source,mapped_scope,task_only,task_probe_op
                 )
                 SELECT scope,kind,retry_after,probe_command,state,updated_at,next_probe_at,
                        probe_attempts,probe_profile,held_since,automatic_probes,
                        probe_outcome_unknown,attention_notified,source,mapped_scope,task_only,task_probe_op
                 FROM provider_holds;
                 DROP TABLE provider_holds;
                 ALTER TABLE provider_holds_new RENAME TO provider_holds;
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
                 UPDATE messages SET owner_wait_closed_at=unixepoch()*1000
                   WHERE recipient=0 AND owner_wait_closed_at IS NULL
                     AND thread IN (SELECT 'task:'||id FROM tasks
                                    WHERE status='held' AND held_reason IN ('budget','gate:budget_extend'))
                     AND json_valid(text)
                     AND json_extract(text,'$.reason') IN
                         ('task_budget','task_gate_budget_extend','budget');
                 UPDATE tasks
                   SET status=CASE
                         WHEN held_reason_before IN ('analysis','children') THEN 'held'
                         WHEN current_attempt_id IS NOT NULL
                           AND COALESCE(prev_status,'ready') IN ('running','claimed','ready') THEN 'held'
                         WHEN prev_status IN ('checking','review','queued') THEN prev_status
                         ELSE 'ready' END,
                       held_reason=CASE
                         WHEN held_reason_before IN ('analysis','children') THEN held_reason_before
                         WHEN current_attempt_id IS NOT NULL
                           AND COALESCE(prev_status,'ready') IN ('running','claimed','ready') THEN 'infra'
                         ELSE NULL END,
                       counters=CASE WHEN COALESCE(held_reason_before,'') NOT IN ('analysis','children')
                         AND current_attempt_id IS NOT NULL
                         AND COALESCE(prev_status,'ready') IN ('running','claimed','ready')
                         THEN json_set(counters,'$.infra_retry',json_object(
                             'rev',rev,'kind','launch','failures',0,'next_at',unixepoch()*1000))
                         ELSE counters END,
                       queue_ticket=CASE WHEN prev_status='queued' AND queue_ticket=0 THEN COALESCE((
                         SELECT MAX(e.seq) FROM events e WHERE e.family='task'
                            AND COALESCE(json_extract(e.data,'$.task_id'),json_extract(e.data,'$.scope.task'))=tasks.id
                         ),0) ELSE queue_ticket END,
                       held_reason_before=NULL,
                       gate_wait=NULL,
                       updated_at=unixepoch()*1000
                 WHERE status='held' AND held_reason IN ('budget','gate:budget_extend');
                 UPDATE tasks SET gate_wait=NULL
                   WHERE status='held' AND held_reason='blocked:owner_stop'
                     AND held_reason_before IN ('budget','gate:budget_extend');",
            ),
            // Pin the oldest eligible first Owner message for roots and chats
            // the original backfill left unpinned: handoff-brief sends now
            // qualify. Agents that already pinned keep their pin.
            (
                FIRST_OWNER_MESSAGE_HANDOFF_VERSION,
                &format!(
                    "UPDATE agents AS a SET first_owner_command = (
                     SELECT c.id FROM commands c INDEXED BY commands_target
                     WHERE c.target = a.id AND {}
                     ORDER BY c.created_at, c.rowid LIMIT 1
                 ) WHERE a.first_owner_command IS NULL AND (a.parent IS NULL OR a.chat = 1);",
                    admission::FIRST_OWNER_MESSAGE_PREDICATE
                ),
            ),
            (
                DAEMON_PANIC_EVIDENCE_VERSION,
                "ALTER TABLE messages ADD COLUMN panic_evidence_json TEXT
                     CHECK(panic_evidence_json IS NULL OR json_valid(panic_evidence_json));",
            ),
            // Guard new codec-1 writes without revalidating retained history:
            // a table CHECK would re-check every historical row and fail the
            // upgrade on one already-fenced definition. Codec-0 rows keep
            // grandfathered legacy encodings, which decode_accepted still
            // reads, and opaque future codecs stay untouched.
            (
                DEFINITIONS_OBJECT_CHECK_VERSION,
                "CREATE TRIGGER accepted_definitions_object_insert BEFORE INSERT
                     ON accepted_definitions WHEN NEW.codec_version = 1
                     AND json_type(NEW.definition) != 'object'
                 BEGIN SELECT RAISE(ABORT,'new codec-1 definition must be a JSON object'); END;",
            ),
            // Correct pins that a pre-handoff predicate left on a later SEND:
            // when the oldest eligible handoff brief predates the pinned
            // command (or the pin dangles), the brief is the real first Owner
            // input. Already-correct pins are untouched; unpinned agents were
            // covered by migration 194.
            (
                FIRST_OWNER_MESSAGE_REPIN_VERSION,
                &format!(
                    "CREATE TEMP TABLE pin_repoint(agent_id INTEGER PRIMARY KEY, brief_id TEXT);
                     INSERT INTO pin_repoint(agent_id, brief_id)
                     SELECT a.id, (
                         SELECT c.id FROM commands c INDEXED BY commands_target
                         WHERE c.target = a.id AND {} AND c.link_kind = 'handoff'
                         ORDER BY c.created_at, c.rowid LIMIT 1
                     ) FROM agents a
                     WHERE (a.parent IS NULL OR a.chat = 1) AND a.first_owner_command IS NOT NULL;
                     DELETE FROM pin_repoint WHERE brief_id IS NULL;
                     DELETE FROM pin_repoint WHERE EXISTS (
                         SELECT 1 FROM agents a
                         JOIN commands pinned ON pinned.id = a.first_owner_command
                         JOIN commands brief ON brief.id = pin_repoint.brief_id
                         WHERE a.id = pin_repoint.agent_id
                           AND (pinned.created_at, pinned.rowid) <= (brief.created_at, brief.rowid));
                     UPDATE agents SET first_owner_command = (
                         SELECT brief_id FROM pin_repoint WHERE agent_id = agents.id
                     ) WHERE id IN (SELECT agent_id FROM pin_repoint);
                     DROP TABLE pin_repoint;",
                    admission::FIRST_OWNER_MESSAGE_PREDICATE
                ),
            ),
            (
                TASK_ADOPTION_RECEIPT_VERSION,
                "CREATE TABLE task_adoption_receipts (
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
                     ON task_adoption_receipts(task_id, state);",
            ),
            // Readbacks orphaned by the pre-fix Owner-stop path: a readback
            // left sending/unknown whose Attempt later confirmed a Stop is
            // moot, because the Stop proves that process family exited. Only
            // readbacks older than the confirming Stop are settled, so a
            // readback from a newer start cycle is never touched. The Stop's
            // confirmation time becomes the settlement time.
            (
                SUPERSEDED_READBACK_SETTLE_VERSION,
                "UPDATE task_runtime_intents
                 SET state='confirmed_absent',
                     updated_at=(SELECT MAX(s.updated_at) FROM task_runtime_intents s
                                 WHERE s.task_id=task_runtime_intents.task_id
                                   AND s.gen=task_runtime_intents.gen
                                   AND s.attempt_id=task_runtime_intents.attempt_id
                                   AND s.kind='stop' AND s.state='confirmed_absent'
                                   AND (s.created_at, s.op_id) >
                                       (task_runtime_intents.created_at, task_runtime_intents.op_id))
                 WHERE kind='readback' AND state IN ('sending','unknown')
                   AND EXISTS (SELECT 1 FROM task_runtime_intents s
                               WHERE s.task_id=task_runtime_intents.task_id
                                 AND s.gen=task_runtime_intents.gen
                                 AND s.attempt_id=task_runtime_intents.attempt_id
                                 AND s.kind='stop' AND s.state='confirmed_absent'
                                 AND (s.created_at, s.op_id) >
                                     (task_runtime_intents.created_at, task_runtime_intents.op_id));",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, Some(version))?;
            }
        }
        if current < TASK_PLAN_REPLAY_PROOF_VERSION {
            self.migrate_task_plan_replay_proof()?;
        }
        for (version, sql) in [
            // Adoptions that wait for an Owner claim gate keep their Task,
            // gate and session binding without an Attempt yet. The admitted
            // receipt table requires a bound attempt, so pending adoptions
            // live here until the approval-time claim binds them.
            (
                TASK_ADOPTION_PENDING_VERSION,
                "CREATE TABLE task_adoption_pending (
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
                     ON task_adoption_pending(task_id);",
            ),
            // Stores that applied the original migration 200 keep their
            // unrecorded holes: the scheduler holds on those until the Owner
            // accepts a fresh trigger revision past them.
            (
                EVENT_COMPACTION_COVERAGE_VERSION,
                "CREATE TABLE IF NOT EXISTS event_compaction_coverage (
                     seq INTEGER PRIMARY KEY
                 );",
            ),
            // The trigger scan resolves a tombstoned hole against the
            // subscriber's kind, so record each removed row's kind. Every
            // tombstone ever written comes from the plan-replay compaction,
            // which only removes task.plan_replayed rows.
            (
                EVENT_COMPACTION_KIND_VERSION,
                "ALTER TABLE event_compaction_coverage ADD COLUMN kind TEXT;
                 UPDATE event_compaction_coverage SET kind='task.plan_replayed'
                 WHERE kind IS NULL;",
            ),
            (
                CLEANUP_LISTING_INDEX_VERSION,
                "ALTER TABLE artifacts ADD COLUMN cleanup_rank INTEGER AS (
                    CASE WHEN json_valid(body) THEN CASE json_extract(body,'$.kind')
                        WHEN 'worktree' THEN 1
                        WHEN 'branch' THEN 2
                        WHEN 'native_session' THEN 2
                        ELSE 0
                    END END
                 ) VIRTUAL;
                 ALTER TABLE artifacts ADD COLUMN cleanup_state TEXT AS (
                    CASE WHEN json_valid(body) THEN json_extract(body,'$.state') END
                 ) VIRTUAL;
                 ALTER TABLE artifacts ADD COLUMN cleanup_project TEXT AS (
                    CASE WHEN json_valid(body) THEN json_extract(body,'$.project') END
                 ) VIRTUAL;
                 ALTER TABLE artifacts ADD COLUMN cleanup_created INTEGER AS (
                    CASE WHEN json_valid(body) THEN json_extract(body,'$.created_at') END
                 ) VIRTUAL;
                 CREATE INDEX artifacts_cleanup_listing ON artifacts(cleanup_rank,seq)
                    WHERE cleanup_state IN ('registered','unknown');
                 CREATE INDEX artifacts_cleanup_project ON artifacts(cleanup_project,cleanup_rank,seq)
                    WHERE cleanup_state IN ('registered','unknown');
                 CREATE INDEX artifacts_cleanup_older ON artifacts(cleanup_rank,cleanup_created,seq)
                    WHERE cleanup_state IN ('registered','unknown');
                 CREATE INDEX artifacts_cleanup_project_older ON artifacts(cleanup_project,cleanup_rank,cleanup_created,seq)
                    WHERE cleanup_state IN ('registered','unknown');
                 CREATE INDEX artifacts_seq ON artifacts(seq);",
            ),
            (
                CLEANUP_CORRUPT_ARTIFACT_INDEX_VERSION,
                "CREATE INDEX artifacts_cleanup_corrupt ON artifacts(seq)
                    WHERE NOT json_valid(body);",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, Some(version))?;
            }
        }
        if current < AGENT_JOURNAL_CURSOR_VERSION {
            // Keep the legacy cutoff and both version markers in one transaction.
            // A restart must never mistake a partial upgrade for an existing 206 Store.
            self.migrate_sql(
                &format!(
                    "ALTER TABLE work_truth_cursor RENAME TO work_truth_cursor_legacy;
                 CREATE TABLE work_truth_cursor (
                     id INTEGER PRIMARY KEY,
                     agent INTEGER UNIQUE REFERENCES agents(id) ON DELETE CASCADE,
                     seq INTEGER NOT NULL,
                     legacy_readback_through INTEGER,
                     CHECK((id=1 AND agent IS NULL) OR (agent IS NOT NULL AND id=-agent))
                 );
                 INSERT INTO work_truth_cursor(id,seq,legacy_readback_through)
                 SELECT id,seq,COALESCE((SELECT seq FROM sqlite_sequence WHERE name='events'),seq)
                 FROM work_truth_cursor_legacy;
                 DROP TABLE work_truth_cursor_legacy;
                 ALTER TABLE git_checkpoints ADD COLUMN inherited_task_command TEXT;
                 INSERT INTO schema_migrations(version) VALUES ({AGENT_JOURNAL_CURSOR_VERSION});"
                ),
                Some(LEGACY_JOURNAL_READBACK_VERSION),
            )?;
        } else if current < LEGACY_JOURNAL_READBACK_VERSION {
            self.migrate_sql(
                "ALTER TABLE work_truth_cursor ADD COLUMN legacy_readback_through INTEGER;",
                Some(LEGACY_JOURNAL_READBACK_VERSION),
            )?;
        }
        if current < SESSION_USAGE_SUBJECT_VERSION {
            self.migrate_sql(
                &format!(
                    "ALTER TABLE session_usage ADD COLUMN native_scope TEXT;
                     ALTER TABLE session_usage ADD COLUMN native_ref TEXT
                       CHECK ((native_scope IS NULL) = (native_ref IS NULL));
                     UPDATE session_usage AS usage
                     SET native_scope = ready.native_scope, native_ref = ready.native_ref
                     FROM ({}) AS ready
                     WHERE usage.agent = ready.agent AND usage.generation = ready.generation;",
                    native_events::SESSION_USAGE_READY_SQL
                ),
                Some(SESSION_USAGE_SUBJECT_VERSION),
            )?;
        }
        if current < TASK_MAIL_VERSION {
            // Positive recipients are Agents, zero is Owner. Task mail has
            // no Agent notice and binds both endpoints to the admitted rev.
            self.migrate_sql(
                "ALTER TABLE messages ADD COLUMN sender_attempt TEXT;
                 ALTER TABLE messages ADD COLUMN sender_rev INTEGER;
                 ALTER TABLE messages ADD COLUMN recipient_task TEXT;
                 ALTER TABLE messages ADD COLUMN recipient_attempt TEXT;
                 ALTER TABLE messages ADD COLUMN recipient_rev INTEGER
                   CHECK (recipient <> -1 OR (wake=0 AND recipient_task IS NOT NULL
                     AND recipient_attempt IS NOT NULL AND recipient_rev IS NOT NULL
                     AND sender_attempt IS NOT NULL AND sender_rev IS NOT NULL));
                 CREATE INDEX messages_task_inbox ON messages(recipient_task,recipient_attempt,recipient_rev,read_at,id)
                   WHERE recipient=-1;",
                Some(TASK_MAIL_VERSION),
            )?;
        }
        Ok(())
    }
}

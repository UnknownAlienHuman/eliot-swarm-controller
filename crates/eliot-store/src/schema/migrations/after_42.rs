use super::*;

impl Store {
    pub(super) fn migrate_after_42(&mut self, current: i64) -> Result<()> {
        for (version, sql) in [
            (
                43,
                "ALTER TABLE commands ADD COLUMN assignment_busy INTEGER NOT NULL DEFAULT 0
                     CHECK(assignment_busy IN (0,1));
                 DROP INDEX commands_assignment;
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
                 UPDATE commands SET assignment_busy = EXISTS (
                     SELECT 1 FROM assignment_busy_membership m
                     WHERE m.launch_id=commands.id)
                   WHERE verb='launch' AND json_extract(args,'$.assignment.key') IS NOT NULL;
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
                 INSERT INTO schema_migrations(version) VALUES (43);",
            ),
            (
                44,
                "CREATE INDEX commands_turn_unknown
                    ON commands(target, generation, turn_id, state, id)
                    WHERE state IN ('accepted','queued','dispatched','unknown');
                  INSERT INTO schema_migrations(version) VALUES (44);",
            ),
            (
                45,
                "ALTER TABLE turns ADD COLUMN preceded_by TEXT;
                  INSERT INTO schema_migrations(version) VALUES (45);",
            ),
            (
                46,
                "CREATE TABLE artifacts (id TEXT PRIMARY KEY, agent INTEGER NOT NULL REFERENCES agents(id), generation INTEGER NOT NULL, path TEXT NOT NULL UNIQUE, body TEXT NOT NULL);
                 CREATE INDEX artifacts_owner ON artifacts(agent,generation);
                 CREATE TABLE cleanup_plans (id TEXT PRIMARY KEY, principal TEXT NOT NULL, body TEXT NOT NULL, apply_id TEXT UNIQUE);
                 INSERT INTO schema_migrations(version) VALUES (46);",
            ),
            (
                47,
                "CREATE INDEX writes_principal_method ON writes(principal, method);
                 INSERT INTO schema_migrations(version) VALUES (47);",
            ),
            (
                48,
                "ALTER TABLE agents ADD COLUMN archived INTEGER NOT NULL DEFAULT 0 CHECK(archived IN (0,1));
                ALTER TABLE agents ADD COLUMN chat INTEGER NOT NULL DEFAULT 0 CHECK(chat IN (0,1));
                CREATE INDEX agents_list_archived ON agents(archived,id);
                INSERT INTO schema_migrations(version) VALUES (48);",
            ),
            (
                49,
                "CREATE INDEX events_heavy_agent_generation
                     ON events(agent, generation, seq) WHERE kind = 'activity.heavy';
                 INSERT INTO schema_migrations(version) VALUES (49);",
            ),
            (
                50,
                "CREATE INDEX processes_live_owner ON processes(owner)
                     WHERE state IN ('running','unknown');
                 INSERT INTO schema_migrations(version) VALUES (50);",
            ),
            (
                51,
                "CREATE INDEX events_git_hints ON events(agent, generation, seq)
                 WHERE kind = 'tool.completed' AND native_id IS NOT NULL
                   AND source NOT IN ('git', 'os', 'daemon')
                   AND json_extract(data, '$.tool') = 'fileChange'
                   AND json_extract(data, '$.status') = 'completed'
                   AND (CASE WHEN json_type(data, '$.changed_paths') = 'array'
                             THEN json_array_length(data, '$.changed_paths') > 0 ELSE 0 END
                        OR json_type(data, '$.changed_paths_truncated') = 'true'
                        OR json_type(data, '$.redacted') = 'true');
                 INSERT INTO schema_migrations(version) VALUES (51);",
            ),
            (
                52,
                "CREATE TABLE custody_binding (
                     singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                     store_id TEXT NOT NULL, data_dir BLOB NOT NULL, namespace TEXT NOT NULL
                 );
                 ALTER TABLE agents ADD COLUMN custody_namespace TEXT;
                 UPDATE agents SET custody_namespace = (SELECT id FROM store_identity WHERE singleton = 1)
                   WHERE observe_only = 0 AND EXISTS (
                     SELECT 1 FROM events WHERE events.agent = agents.id
                       AND events.generation = agents.generation AND kind = 'agent.starting'
                       AND seq > (SELECT since_seq FROM store_identity WHERE singleton = 1)
                   );
                 INSERT INTO schema_migrations(version) VALUES (52);",
            ),
            (
                53,
                "ALTER TABLE agents ADD COLUMN project_scope TEXT;
                 CREATE INDEX agents_list_project_scope
                   ON agents(COALESCE(project_scope, project), id);
                 INSERT INTO schema_migrations(version) VALUES (53);",
            ),
            (
                54,
                "ALTER TABLE rule_state ADD COLUMN source_present INTEGER NOT NULL DEFAULT 1
                   CHECK(source_present IN (0, 1));
                 CREATE TABLE paused_assignment_timers (rule TEXT NOT NULL PRIMARY KEY);
                 INSERT INTO schema_migrations(version) VALUES (54);",
            ),
            (
                55,
                "CREATE TABLE project_assignments (
                     project TEXT PRIMARY KEY,
                     manager INTEGER,
                     manager_generation INTEGER,
                     epoch INTEGER NOT NULL CHECK(epoch > 0),
                     revision INTEGER NOT NULL CHECK(revision > 0),
                     start_command TEXT,
                     CHECK((manager IS NULL) = (manager_generation IS NULL))
                 );
                 ALTER TABLE commands ADD COLUMN assignment_binding TEXT;
                 ALTER TABLE cleanup_plans ADD COLUMN assignment_binding TEXT;
                 INSERT INTO schema_migrations(version) VALUES (55);",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, None)?;
            }
        }
        if current < 58 {
            // v58 adds the four store performance indexes. Databases
            // migrated on this branch before the reconciliation
            // carry the prune index under v55 without the origin/main v55
            // project-assignment tables (max version 55, no assignments).
            // Backfill the assignment tables here so the v58 upgrade heals
            // them; fresh and origin/main databases already have them and
            // take no extra write.
            let has_assignments: bool = self
                .connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='project_assignments')",
                    [],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if !has_assignments {
                self.migrate_sql(
                    "CREATE TABLE project_assignments (
                         project TEXT PRIMARY KEY,
                         manager INTEGER,
                         manager_generation INTEGER,
                         epoch INTEGER NOT NULL CHECK(epoch > 0),
                         revision INTEGER NOT NULL CHECK(revision > 0),
                         start_command TEXT,
                         CHECK((manager IS NULL) = (manager_generation IS NULL))
                     );
                     ALTER TABLE commands ADD COLUMN assignment_binding TEXT;
                     ALTER TABLE cleanup_plans ADD COLUMN assignment_binding TEXT;",
                    None,
                )?;
            }
        }
        for (version, sql) in [
            (
                56,
                // Events and write receipts can both expire while a turn survives.
                // Only exact retained evidence can classify a pre-56 completion.
                "ALTER TABLE turns ADD COLUMN resolution_source TEXT
                   CHECK(resolution_source IS NULL OR resolution_source IN ('owner', 'unknown'));
                 UPDATE turns SET resolution_source = 'unknown' WHERE state = 'completed';
                 WITH evidence(agent, generation, turn_id, owner_assertion) AS (
                     SELECT 'a' || agent, generation, json_extract(data, '$.turn_id'),
                            kind = 'turn.resolved'
                       FROM events
                      WHERE kind IN ('turn.completed', 'turn.resolved')
                        AND (kind = 'turn.completed' AND native_id IS NOT NULL
                             OR kind = 'turn.resolved' AND source = 'daemon')
                     UNION ALL
                     SELECT json_extract(result, '$.agent'), json_extract(result, '$.generation'),
                            json_extract(result, '$.turn_id'), 1
                       FROM writes
                      WHERE method = 'turn.resolve' AND principal = 'owner'
                 ), terminal_sources AS (
                     SELECT agent, generation, turn_id, MAX(owner_assertion) AS owner_assertion
                       FROM evidence GROUP BY agent, generation, turn_id
                 )
                 UPDATE turns
                    SET resolution_source = CASE owner_assertion WHEN 1 THEN 'owner' ELSE NULL END
                   FROM terminal_sources
                  WHERE turns.agent = CAST(substr(terminal_sources.agent, 2) AS INTEGER)
                    AND terminal_sources.agent = 'a' || turns.agent
                    AND terminal_sources.generation = turns.generation
                    AND terminal_sources.turn_id = turns.turn_id
                    AND turns.state = 'completed';
                 INSERT INTO schema_migrations(version) VALUES (56);",
            ),
            (
                57,
                "ALTER TABLE project_assignments ADD COLUMN workspace_path TEXT;
                 ALTER TABLE project_assignments ADD COLUMN workspace_adopted INTEGER NOT NULL DEFAULT 0
                     CHECK(workspace_adopted IN (0, 1));
                 INSERT INTO schema_migrations(version) VALUES (57);",
            ),
            (
                58,
                "CREATE INDEX IF NOT EXISTS commands_prune_roots ON commands(created_at, id)
                    WHERE parent_command IS NULL;
                 CREATE INDEX IF NOT EXISTS completion_digests_pending_cursor
                    ON completion_digests(delivered_at, created_at, id);
                 CREATE INDEX IF NOT EXISTS agents_list_archived_state
                    ON agents(archived, state, id);
                 CREATE INDEX IF NOT EXISTS workspaces_start_command
                    ON workspaces(start_command_id);
                 INSERT INTO schema_migrations(version) VALUES (58);",
            ),
            (
                59,
                "ALTER TABLE turns ADD COLUMN effective_model TEXT;
                 ALTER TABLE turns ADD COLUMN native_error_message TEXT;
                 INSERT INTO schema_migrations(version) VALUES (59);",
            ),
            (
                60,
                "ALTER TABLE artifacts ADD COLUMN seq INTEGER NOT NULL DEFAULT 0;
                 UPDATE artifacts SET seq = (SELECT COUNT(*) FROM artifacts AS older WHERE older.id <= artifacts.id);
                 INSERT INTO schema_migrations(version) VALUES (60);",
            ),
            (
                61,
                "CREATE TABLE IF NOT EXISTS project_transfers (
                     project TEXT PRIMARY KEY,
                     intent TEXT NOT NULL UNIQUE,
                     saved_context TEXT,
                     launch_command TEXT UNIQUE
                 );
                 ALTER TABLE workspaces ADD COLUMN original_preparation TEXT;
                 INSERT INTO schema_migrations(version) VALUES (61);",
            ),
            (
                62,
                "CREATE TABLE launch_intents (
                     id TEXT PRIMARY KEY REFERENCES writes(id),
                     project TEXT NOT NULL,
                     request TEXT NOT NULL,
                     parent_generation INTEGER,
                     assignment_epoch INTEGER,
                     remote_context TEXT,
                     route TEXT
                 );
                 CREATE INDEX launch_intents_project ON launch_intents(project, id);
                 CREATE TABLE assignment_waits (
                     timer TEXT PRIMARY KEY,
                     revision INTEGER NOT NULL,
                     due INTEGER NOT NULL,
                     project TEXT NOT NULL,
                     reason TEXT NOT NULL,
                     route TEXT
                 );
                INSERT INTO schema_migrations(version) VALUES (62);",
            ),
            // The sidebar's recent order reads one activity key the Store
            // already maintains on the same writes: `updated_at` is bumped
            // by the core reducer on every native event, so no new column
            // is needed, only the index the ordering seeks.
            (
                63,
                "CREATE INDEX IF NOT EXISTS agents_recent ON agents(updated_at DESC, id DESC);
                 INSERT INTO schema_migrations(version) VALUES (63);",
            ),
            (
                64,
                "CREATE TABLE chat_organization (
                     agent INTEGER PRIMARY KEY REFERENCES agents(id),
                     project_link TEXT,
                     tags TEXT NOT NULL DEFAULT '[]'
                 );
                 CREATE INDEX chat_organization_link ON chat_organization(project_link);
                 WITH RECURSIVE chain(chat_id, num) AS (
                     SELECT a.id, a.parent FROM agents a
                     WHERE a.chat = 1 AND a.parent IS NOT NULL
                     UNION ALL
                     SELECT chain.chat_id, p.parent FROM chain
                     JOIN agents p ON p.id = chain.num
                     WHERE chain.num IS NOT NULL
                 ),
                 candidates(chat_id, project) AS (
                     SELECT a.id, a.project FROM agents a
                     WHERE a.chat = 1 AND a.project IS NOT NULL AND a.project <> ''
                       AND EXISTS(SELECT 1 FROM project_registrations r WHERE r.id = a.project)
                     UNION
                     SELECT chain.chat_id, n.project FROM chain
                     JOIN agents n ON n.id = chain.num
                     WHERE n.project IS NOT NULL AND n.project <> ''
                       AND EXISTS(SELECT 1 FROM project_registrations r WHERE r.id = n.project)
                     UNION
                     SELECT a.id, r.id FROM agents a
                     JOIN workspaces w ON w.agent = a.id AND w.phase <> 'removed'
                     JOIN project_registrations r ON r.repo_common_dir = w.repo_common_dir
                     WHERE a.chat = 1
                 ),
                 single(chat_id, project) AS (
                     SELECT chat_id, MIN(project) FROM candidates
                     GROUP BY chat_id HAVING COUNT(DISTINCT project) = 1
                 )
                 INSERT INTO chat_organization(agent, project_link, tags)
                     SELECT single.chat_id, single.project, '[]'
                     FROM single;
                INSERT INTO schema_migrations(version) VALUES (64);",
            ),
            // Menu writes carry the overlay revision they observed; the
            // Store refuses a write whose revision moved (k184b P2).
            (
                65,
                "ALTER TABLE chat_organization ADD COLUMN revision INTEGER NOT NULL DEFAULT 1;
                 INSERT INTO schema_migrations(version) VALUES (65);",
            ),
            // The continue-in-project overlay pointer: which switch source an
            // Agent continues. Plain display text, never a foreign key, so a
            // deleted source leaves it dangling without faulting the writer.
            (
                66,
                "ALTER TABLE chat_organization ADD COLUMN continued_from TEXT;
                 INSERT INTO schema_migrations(version) VALUES (66);",
            ),
            (
                67,
                "ALTER TABLE turns ADD COLUMN tool_calls INTEGER NOT NULL DEFAULT 0 CHECK(tool_calls >= 0);
                 ALTER TABLE turns ADD COLUMN messages INTEGER NOT NULL DEFAULT 0 CHECK(messages >= 0);
                 CREATE TABLE IF NOT EXISTS git_work_state (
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
                 INSERT INTO schema_migrations(version) VALUES (67);",
            ),
            // Exited child pruning seeks the oldest rows first; the partial
            // index holds only that set, not live, plugin or harness rows.
            (
                68,
                "CREATE INDEX processes_exited_child_updated ON processes(updated_at)
                     WHERE state = 'exited' AND role = 'child';
                 INSERT INTO schema_migrations(version) VALUES (68);",
            ),
            // Keep the receipt sequence intact after retiring the budget table.
            (69, "INSERT INTO schema_migrations(version) VALUES (69);"),
            // The code that skipped or rejected a timer's last scheduled
            // slot; NULL once a slot admits its action.
            (
                70,
                "ALTER TABLE timers ADD COLUMN last_outcome TEXT;
                 INSERT INTO schema_migrations(version) VALUES (70);",
            ),
            (
                71,
                "ALTER TABLE provider_holds ADD COLUMN next_probe_at INTEGER
                     CHECK(next_probe_at IS NULL OR next_probe_at >= 0);
                 ALTER TABLE provider_holds ADD COLUMN probe_attempts INTEGER NOT NULL DEFAULT 0
                     CHECK(probe_attempts >= 0);
                 ALTER TABLE provider_holds ADD COLUMN probe_profile TEXT
                     CHECK(probe_profile IS NULL OR length(probe_profile) > 0);
                 UPDATE provider_holds
                 SET probe_profile = CASE
                         WHEN scope LIKE 'profile:%' THEN substr(scope, 9)
                         ELSE (SELECT a.profile FROM agents AS a
                               WHERE CASE
                                   WHEN json_type(a.profile_snapshot, '$.account') = 'text'
                                   THEN 'account:' || json_extract(a.profile_snapshot, '$.account')
                                   ELSE 'profile:' || a.profile
                               END = provider_holds.scope
                               ORDER BY a.updated_at DESC, a.id DESC LIMIT 1)
                     END,
                     next_probe_at = CASE
                         WHEN kind IN ('rate_limit','quota') AND retry_after IS NULL
                              AND state = 'held'
                         THEN updated_at + 60000 ELSE NULL
                     END;
                 CREATE INDEX provider_holds_probe_due ON provider_holds(next_probe_at, scope)
                     WHERE next_probe_at IS NOT NULL;
                 CREATE INDEX provider_holds_reset_due ON provider_holds(retry_after, scope)
                     WHERE retry_after IS NOT NULL AND state = 'held'
                       AND kind IN ('rate_limit','quota');
                 INSERT INTO schema_migrations(version) VALUES (71);",
            ),
            (
                72,
                "ALTER TABLE provider_holds ADD COLUMN held_since INTEGER NOT NULL DEFAULT 0
                     CHECK(held_since >= 0);
                 UPDATE provider_holds SET held_since = updated_at;
                 INSERT INTO schema_migrations(version) VALUES (72);",
            ),
            // Old retry counters include pre-admission deferrals. Charge them
            // conservatively rather than grant a fresh budget on upgrade.
            (
                73,
                &format!(
                "ALTER TABLE provider_holds ADD COLUMN automatic_probes INTEGER NOT NULL DEFAULT 0
                     CHECK(automatic_probes BETWEEN 0 AND {limit});
                 ALTER TABLE provider_holds ADD COLUMN probe_outcome_unknown INTEGER NOT NULL DEFAULT 0
                     CHECK(probe_outcome_unknown IN (0,1));
                 UPDATE provider_holds
                 SET automatic_probes = MIN({limit}, probe_attempts + CASE WHEN state='probing' THEN 1 ELSE 0 END),
                     next_probe_at = CASE WHEN probe_attempts >= {limit} THEN NULL ELSE next_probe_at END;
                 INSERT INTO schema_migrations(version) VALUES (73);",
                    limit = core::MAX_AUTOMATIC_PROVIDER_PROBES,
                ),
            ),
            (
                74,
                "CREATE INDEX source_state_open_gap_seq ON source_state(gap_seq)
                     WHERE state = 'open' AND gap_seq IS NOT NULL AND gap_from IS NOT NULL;
                 INSERT INTO schema_migrations(version) VALUES (74);",
            ),
            (
                75,
                "CREATE INDEX messages_presentation_command ON messages(presentation_command)
                     WHERE presentation_command IS NOT NULL;
                 CREATE INDEX mail_notices_open_notice_command ON mail_notices(open_notice_command)
                     WHERE open_notice_command IS NOT NULL;
                 CREATE INDEX writes_created_at ON writes(created_at, id);
                 INSERT INTO schema_migrations(version) VALUES (75);",
            ),
            (
                76,
                "ALTER TABLE turns ADD COLUMN start_command_id TEXT;
                 WITH event_facts AS (
                     SELECT e.agent, e.generation,
                            json_extract(e.data, '$.turn_id') AS turn_id,
                            json_extract(e.data, '$.command_id') AS command_id
                     FROM events e
                     WHERE e.kind = 'turn.started'
                       AND e.agent IS NOT NULL AND e.generation IS NOT NULL
                       AND json_type(e.data, '$.turn_id') = 'text'
                       AND json_type(e.data, '$.command_id') = 'text'
                       AND length(json_extract(e.data, '$.turn_id')) > 0
                       AND length(json_extract(e.data, '$.command_id')) > 0
                 ), invalid_event_bindings AS (
                     SELECT DISTINCT f.agent, f.generation, f.turn_id
                     FROM event_facts f
                     JOIN commands c ON c.id = f.command_id
                     WHERE c.target IS NOT f.agent
                        OR c.generation IS NOT f.generation
                        OR c.verb != 'send'
                        OR c.turn_id IS NOT f.turn_id
                 ), candidates AS (
                     SELECT f.agent, f.generation, f.turn_id, f.command_id
                     FROM event_facts f
                     LEFT JOIN commands c ON c.id = f.command_id
                     WHERE c.id IS NULL
                        OR (c.target = f.agent AND c.generation = f.generation
                            AND c.verb = 'send' AND c.turn_id = f.turn_id)
                     UNION ALL
                     SELECT c.target, c.generation, c.turn_id, c.id
                     FROM commands c
                     WHERE c.target IS NOT NULL AND c.generation IS NOT NULL
                       AND c.turn_id IS NOT NULL AND c.verb = 'send'
                       AND NOT EXISTS (
                           SELECT 1 FROM invalid_event_bindings i
                           WHERE i.agent = c.target AND i.generation = c.generation
                             AND i.turn_id = c.turn_id
                       )
                 ), unique_bindings AS (
                     SELECT agent, generation, turn_id, MIN(command_id) AS command_id
                     FROM candidates
                     GROUP BY agent, generation, turn_id
                     HAVING COUNT(DISTINCT command_id) = 1
                 )
                 UPDATE turns
                 SET start_command_id = (
                     SELECT u.command_id FROM unique_bindings u
                     WHERE u.agent = turns.agent AND u.generation = turns.generation
                       AND u.turn_id = turns.turn_id
                 )
                 WHERE EXISTS (
                     SELECT 1 FROM unique_bindings u
                     WHERE u.agent = turns.agent AND u.generation = turns.generation
                       AND u.turn_id = turns.turn_id
                 );
                 INSERT INTO schema_migrations(version) VALUES (76);",
            ),
            (
                77,
                "CREATE TABLE git_committed_oids (
                     agent INTEGER NOT NULL,
                     generation INTEGER NOT NULL,
                     source TEXT NOT NULL DEFAULT 'git' CHECK(source = 'git'),
                     oid TEXT NOT NULL,
                     PRIMARY KEY(agent, generation, oid),
                     FOREIGN KEY(agent, generation, source)
                         REFERENCES source_state(agent, generation, source) ON DELETE CASCADE
                 ) WITHOUT ROWID;
                 INSERT OR IGNORE INTO git_committed_oids(agent, generation, oid)
                 SELECT DISTINCT e.agent, e.generation, json_extract(e.data, '$.oid')
                 FROM events e
                 JOIN source_state s ON s.agent = e.agent AND s.generation = e.generation
                     AND s.source = 'git' AND s.state = 'open'
                 JOIN agents a ON a.id = e.agent AND a.generation = e.generation
                 WHERE e.source = 'git' AND e.kind = 'git.committed'
                   AND e.agent IS NOT NULL AND e.generation IS NOT NULL
                   AND json_type(e.data, '$.oid') = 'text'
                   AND length(json_extract(e.data, '$.oid')) > 0;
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
                 INSERT INTO schema_migrations(version) VALUES (77);",
            ),
            (
                78,
                "ALTER TABLE turns ADD COLUMN insertion_seq INTEGER NOT NULL DEFAULT 0;
                 UPDATE turns SET insertion_seq = rowid;
                 CREATE TABLE turn_insertion_sequence (
                     singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                     last_seq INTEGER NOT NULL CHECK(last_seq >= 0)
                 );
                 INSERT INTO turn_insertion_sequence
                     SELECT 1, COALESCE(MAX(insertion_seq), 0) FROM turns;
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
                 );
                 INSERT INTO agent_generation_reasons(agent, generation, reason)
                 SELECT t.agent, t.generation,
                     CASE
                         WHEN t.generation = 1 AND EXISTS (
                             SELECT 1 FROM commands c
                             WHERE c.target = t.agent AND c.generation = t.generation
                               AND c.verb = 'launch' AND c.link_kind = 'switch' AND c.ordinal = 0
                         ) THEN 'switch'
                         WHEN t.generation = 1 AND EXISTS (
                             SELECT 1 FROM commands c
                             WHERE c.target = t.agent AND c.generation = t.generation
                               AND c.verb = 'launch'
                         ) THEN 'launch'
                         ELSE 'unknown'
                     END
                 FROM (SELECT DISTINCT agent, generation FROM turns) t;
                 INSERT INTO schema_migrations(version) VALUES (78);",
            ),
            (
                79,
                "CREATE INDEX events_monitoring_agent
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
                 ALTER TABLE provider_holds ADD COLUMN attention_notified INTEGER NOT NULL DEFAULT 0
                     CHECK(attention_notified IN (0,1));
                 INSERT INTO schema_migrations(version) VALUES (79);",
            ),
            // A legacy cursor preserves only the latest name. Recover older
            // names from surviving launches before command retention runs.
            (
                80,
                "CREATE TABLE assignment_admissions (
                     assignment_key TEXT NOT NULL,
                     brief TEXT NOT NULL,
                     PRIMARY KEY (assignment_key, brief)
                 ) WITHOUT ROWID;
                 INSERT OR IGNORE INTO assignment_admissions
                 SELECT json_extract(args,'$.assignment.key'),
                        json_extract(args,'$.assignment.brief')
                 FROM commands
                 WHERE verb='launch' AND principal='owner'
                   AND json_type(args,'$.assignment.key')='text'
                   AND json_type(args,'$.assignment.brief')='text';
                 INSERT OR IGNORE INTO assignment_admissions
                 SELECT substr(key, length('assignment.') + 1),
                        json_extract(value,'$.cursor')
                 FROM vars
                 WHERE scope='global' AND key GLOB 'assignment.*'
                   AND set_by='owner' AND note='automation assignment cursor'
                   AND json_type(value,'$.cursor')='text';
                 INSERT INTO schema_migrations(version) VALUES (80);",
            ),
            (
                81,
                "CREATE TABLE assignment_legacy_floors (
                     assignment_key TEXT PRIMARY KEY,
                     cursor TEXT NOT NULL
                 ) WITHOUT ROWID;
                 INSERT OR IGNORE INTO assignment_legacy_floors (assignment_key, cursor)
                 SELECT substr(key, length('assignment.') + 1),
                        json_extract(value,'$.cursor')
                 FROM vars
                 WHERE scope='global' AND key GLOB 'assignment.*'
                   AND set_by='owner' AND note='automation assignment cursor'
                   AND json_type(value,'$.cursor')='text';
                 INSERT INTO schema_migrations(version) VALUES (81);",
            ),
            (
                82,
                "CREATE TABLE agent_wakes (
                     id TEXT PRIMARY KEY,
                     agent INTEGER NOT NULL REFERENCES agents(id),
                     generation INTEGER NOT NULL CHECK(generation > 0),
                     turn_id TEXT NOT NULL,
                     condition TEXT NOT NULL CHECK(json_valid(condition)),
                     state TEXT NOT NULL CHECK(state IN (
                         'waiting', 'satisfied', 'delivery_pending',
                         'delivered', 'not_matched', 'failed', 'unknown', 'stale', 'expired'
                     )),
                     fact TEXT,
                     delivery_command_id TEXT NOT NULL UNIQUE,
                     delivery_attempts INTEGER NOT NULL DEFAULT 0 CHECK(delivery_attempts >= 0),
                     delivery_next_at INTEGER NOT NULL DEFAULT 0,
                     created_at INTEGER NOT NULL,
                     expires_at INTEGER NOT NULL CHECK(expires_at > created_at),
                     settled_at INTEGER,
                     FOREIGN KEY(agent, generation, turn_id)
                         REFERENCES turns(agent, generation, turn_id)
                 );
                 CREATE INDEX agent_wakes_state_cursor
                     ON agent_wakes(state, created_at, id);
                 CREATE UNIQUE INDEX agent_wakes_one_open_per_generation
                     ON agent_wakes(agent, generation)
                     WHERE state IN ('waiting','satisfied','delivery_pending');
                 INSERT INTO schema_migrations(version) VALUES (82);",
            ),
            (
                83,
                "ALTER TABLE agents ADD COLUMN instruction_delivery TEXT;
                 INSERT INTO schema_migrations(version) VALUES (83);",
            ),
            (
                84,
                "ALTER TABLE agents ADD COLUMN policy_applied INTEGER NOT NULL DEFAULT 0
                     CHECK(policy_applied IN (0,1));
                 ALTER TABLE agents ADD COLUMN policy_opt_out_reason TEXT;
                 CREATE INDEX agents_project_policy_window ON agents(project, created_at, id)
                     WHERE origin = 'eliot';
                 INSERT INTO schema_migrations(version) VALUES (84);",
            ),
            (
                85,
                "ALTER TABLE launch_intents ADD COLUMN owner_process TEXT;
                 INSERT INTO schema_migrations(version) VALUES (85);",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, None)?;
            }
        }
        if current < 86 {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            for indexes in autonomy::INDEXES {
                tx.execute_batch(indexes).map_err(sql_error!())?;
            }
            tx.execute("INSERT INTO schema_migrations(version) VALUES (86)", [])
                .map_err(sql_error!())?;
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        if current < 87 {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            tx.execute_batch(
                "ALTER TABLE rule_state ADD COLUMN rate_limited_firings INTEGER NOT NULL DEFAULT 0
                     CHECK(rate_limited_firings >= 0);
                 CREATE INDEX commands_fact_note_settlements ON commands(updated_at)
                     WHERE verb = 'inject' AND principal GLOB 'swarm_note:*';
                 INSERT INTO schema_migrations(version) VALUES (87);",
            )
            .map_err(sql_error!())?;
            tx.execute_batch(&format!(
                "CREATE INDEX events_context_moves ON events(ts, seq) WHERE ({});",
                context::notes::MOVE_EVENTS,
            ))
            .map_err(sql_error!())?;
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        for (version, sql) in [
            (
                88,
                "CREATE TABLE context_notes_cursor (id INTEGER PRIMARY KEY CHECK(id=1), seq INTEGER NOT NULL);
                 INSERT INTO context_notes_cursor VALUES(1, COALESCE((SELECT seq FROM sqlite_sequence WHERE name='events'), 0));
                 CREATE TABLE context_noted_paths (
                     agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                     generation INTEGER NOT NULL, kind TEXT NOT NULL, path_key TEXT NOT NULL,
                     turn_id TEXT NOT NULL, note_id TEXT NOT NULL,
                     PRIMARY KEY(agent, generation, kind, path_key)
                 ) WITHOUT ROWID;
                 CREATE INDEX context_noted_paths_turn ON context_noted_paths(agent,generation,turn_id,note_id);
                 INSERT INTO schema_migrations(version) VALUES(88);",
            ),
            (
                89,
                "CREATE TABLE git_integration_custody (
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
                 INSERT INTO schema_migrations(version) VALUES (89);",
            ),
            (
                91,
                "ALTER TABLE launch_intents ADD COLUMN owner_automation INTEGER NOT NULL
                     DEFAULT 0 CHECK(owner_automation IN (0,1));
                 ALTER TABLE assignment_waits ADD COLUMN owner_automation INTEGER NOT NULL
                     DEFAULT 1 CHECK(owner_automation IN (0,1));
                 INSERT INTO schema_migrations(version) VALUES(91);",
            ),
            (
                92,
                "CREATE TABLE owner_inbox_snoozes (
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
                     WHERE kind IN ('provider.hold_updated','provider.hold_probe_started','provider.hold_probe_budget_exhausted',
                                    'provider.hold_probe_outcome_unknown','provider.hold_cleared','provider.hold_probe_deferred');
                 CREATE INDEX owner_inbox_timer_events
                     ON events(CAST(json_extract(data,'$.rule') AS TEXT),json_extract(data,'$.schedule_revision'),seq)
                     WHERE kind IN ('rule.fired','rule.skipped','rule.rejected');
                 CREATE INDEX owner_inbox_active_goals ON goals(agent,mode)
                     WHERE json_extract(state,'$.status') IN ('active','blocked');
                 CREATE INDEX owner_inbox_unknown_turns ON turns(agent,generation,turn_id)
                     WHERE state='unknown';
                 INSERT INTO schema_migrations(version) VALUES (92);",
            ),
            (
                94,
                "CREATE TABLE goal_check_history (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     project_id TEXT NOT NULL,
                     check_digest TEXT NOT NULL CHECK(length(check_digest) = 64),
                     duration_ms INTEGER NOT NULL CHECK(duration_ms >= 0)
                 );
                 CREATE INDEX goal_check_history_identity
                     ON goal_check_history(project_id, check_digest, id DESC);
                 CREATE INDEX attention_turn_endpoints
                     ON events(agent, generation, kind, json_extract(data, '$.turn_id'), seq)
                     WHERE kind = 'turn.started' OR kind = 'turn.completed';
                 CREATE INDEX attention_history_events
                     ON events(agent, generation, kind, seq)
                     WHERE kind = 'source.gap' OR kind = 'x.user.agent.attention'
                        OR kind = 'command.dispatched';
                 INSERT INTO schema_migrations(version) VALUES (94);",
            ),
            // Grandfather reservations already duplicated by older daemons.
            // Preserve every custody record. Admission still checks all rows.
            (
                95,
                "ALTER TABLE workspaces ADD COLUMN branch_reservation INTEGER NOT NULL
                     DEFAULT 1 CHECK(branch_reservation IN (0,1));
                 UPDATE workspaces SET branch_reservation = 0 WHERE agent IN (
                     SELECT agent FROM (
                         SELECT agent, ROW_NUMBER() OVER (
                             PARTITION BY repo_common_dir, requested_branch ORDER BY agent
                         ) AS reservation_rank FROM workspaces WHERE phase <> 'removed'
                     ) WHERE reservation_rank > 1
                 );
                 CREATE UNIQUE INDEX workspaces_live_branch_reservation
                     ON workspaces(repo_common_dir, requested_branch)
                     WHERE phase <> 'removed' AND branch_reservation = 1;
                 INSERT INTO schema_migrations(version) VALUES (95);",
            ),
            (
                96,
                "ALTER TABLE rule_state ADD COLUMN suppressed_count INTEGER NOT NULL DEFAULT 0
                     CHECK(suppressed_count >= 0);
                 CREATE TABLE rule_once_keys (
                     principal TEXT NOT NULL,
                     rule TEXT NOT NULL,
                     key_digest BLOB NOT NULL CHECK(length(key_digest) = 32),
                     fired_at INTEGER NOT NULL,
                     expires_at INTEGER NOT NULL,
                     PRIMARY KEY(principal, rule, key_digest),
                     FOREIGN KEY(principal, rule) REFERENCES rule_state(principal, rule)
                         ON DELETE CASCADE
                 );
                 CREATE INDEX rule_once_keys_oldest ON rule_once_keys(principal, rule, fired_at, key_digest);
                 CREATE TABLE rule_key_usage (
                     action_id TEXT PRIMARY KEY REFERENCES commands(id) ON DELETE CASCADE,
                     principal TEXT NOT NULL,
                     rule TEXT NOT NULL,
                     key_digest BLOB NOT NULL CHECK(length(key_digest) = 32),
                     used_at INTEGER NOT NULL
                 );
                 CREATE INDEX rule_key_usage_window
                     ON rule_key_usage(principal, rule, key_digest, used_at);
                 INSERT INTO schema_migrations(version) VALUES (96);",
            ),
            (
                97,
                "ALTER TABLE agents ADD COLUMN owner_rules_delivery TEXT;
                 INSERT INTO schema_migrations(version) VALUES (97);",
            ),
            (
                98,
                "CREATE TABLE background_process_wakes (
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
                     settled_at INTEGER,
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
                 INSERT INTO schema_migrations(version) VALUES (98);",
            ),
            (
                99,
                "CREATE INDEX IF NOT EXISTS events_turn_notice
                     ON events(agent, generation, json_extract(data, '$.turn_id'), seq DESC)
                     WHERE kind = 'turn.notice';
                 CREATE INDEX IF NOT EXISTS events_turn_lifecycle
                     ON events(agent, generation, seq DESC)
                     WHERE kind IN ('turn.started', 'turn.completed', 'turn.unknown');
                 CREATE INDEX IF NOT EXISTS events_agent_lost
                     ON events(agent, generation, seq DESC)
                     WHERE kind = 'agent.lost';
                 CREATE INDEX IF NOT EXISTS agents_attention_active
                     ON agents(id)
                     WHERE observe_only = 0 AND state IN ('busy', 'waiting');
                 CREATE INDEX IF NOT EXISTS agents_lost_recent
                     ON agents(updated_at DESC, id DESC)
                     WHERE observe_only = 0 AND state = 'lost';
                 CREATE INDEX IF NOT EXISTS commands_target_active_start
                     ON commands(target, generation, expected_generation)
                     WHERE verb IN ('launch', 'resume')
                       AND state IN ('accepted', 'queued', 'dispatched');
                 INSERT INTO schema_migrations(version) VALUES (99);",
            ),
            (
                100,
                "CREATE INDEX IF NOT EXISTS commands_turn_steer_pending
                     ON commands(target, generation, turn_id, created_at)
                     WHERE verb = 'steer' AND state IN ('accepted', 'queued');
                 INSERT INTO schema_migrations(version) VALUES (100);",
            ),
            (
                101,
                "ALTER TABLE background_process_wakes ADD COLUMN tool_time_basis TEXT
                     CHECK (tool_time_basis IS NULL OR tool_time_basis IN ('native', 'commit'));
                 INSERT INTO schema_migrations(version) VALUES (101);",
            ),
            (
                102,
                "ALTER TABLE turns ADD COLUMN native_trigger TEXT;
                 INSERT INTO schema_migrations(version) VALUES (102);",
            ),
            (
                103,
                "CREATE INDEX commands_owner_control_failures
                     ON commands(target, generation, updated_at DESC)
                     WHERE principal = 'owner'
                       AND verb IN ('stop', 'interrupt')
                       AND state IN ('rejected', 'failed', 'unknown');
                 INSERT INTO schema_migrations(version) VALUES (103);",
            ),
            (
                104,
                "DROP INDEX IF EXISTS commands_owner_control_failures;
                 CREATE INDEX commands_owner_control_results
                     ON commands(target, generation, created_at DESC)
                     WHERE principal = 'owner'
                       AND (parent_command IS NULL OR link_kind = 'selector')
                       AND verb IN ('stop', 'interrupt')
                       AND state IN ('applied', 'rejected', 'failed', 'unknown');
                 INSERT INTO schema_migrations(version) VALUES (104);",
            ),
            (
                105,
                "CREATE TABLE native_session_unclassified (
                     harness TEXT NOT NULL,
                     native_scope TEXT NOT NULL,
                     native_ref TEXT NOT NULL,
                     admitted INTEGER NOT NULL CHECK (admitted >= 0),
                     dropped INTEGER NOT NULL CHECK (dropped >= 0),
                     PRIMARY KEY (harness, native_scope, native_ref)
                 ) WITHOUT ROWID;
                 ALTER TABLE source_state ADD COLUMN last_batch_dropped INTEGER NOT NULL DEFAULT 0
                     CHECK (last_batch_dropped >= 0);
                 INSERT INTO native_session_unclassified
                 SELECT a.harness, a.native_scope, a.native_ref, count(*), 0
                 FROM events e JOIN agents a ON a.id = e.agent AND a.generation = e.generation
                 WHERE e.kind = 'session.native_unclassified'
                   AND a.native_scope IS NOT NULL AND a.native_ref IS NOT NULL
                 GROUP BY a.harness, a.native_scope, a.native_ref;
                 INSERT INTO schema_migrations(version) VALUES (105);",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, None)?;
            }
        }
        if current < 106 {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            tx.execute_batch("ALTER TABLE provider_holds ADD COLUMN source TEXT;")
                .map_err(sql_error!())?;
            provider_holds::migrate_legacy_holds(&tx)?;
            tx.execute_batch("INSERT INTO schema_migrations(version) VALUES (106);")
                .map_err(sql_error!())?;
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        for (version, sql) in [
            (
                107,
                "ALTER TABLE goal_markers ADD COLUMN custody_closed INTEGER NOT NULL DEFAULT 0
                     CHECK (custody_closed IN (0, 1));
                 INSERT INTO schema_migrations(version) VALUES (107);",
            ),
            (
                108,
                "ALTER TABLE native_child_registrations ADD COLUMN parent_turn_id TEXT;
                 CREATE INDEX native_child_parent_turn
                     ON native_child_registrations(parent, parent_generation, parent_turn_id);
                 INSERT INTO schema_migrations(version) VALUES (108);",
            ),
            (
                109,
                "ALTER TABLE processes ADD COLUMN observed_as_child INTEGER
                     NOT NULL DEFAULT 0 CHECK (observed_as_child IN (0, 1));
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
                 INSERT INTO schema_migrations(version) VALUES (109);",
            ),
            (
                110,
                "ALTER TABLE messages ADD COLUMN wake INTEGER NOT NULL DEFAULT 1 CHECK (wake IN (0, 1));
                 ALTER TABLE messages ADD COLUMN inline_ack_pending INTEGER NOT NULL DEFAULT 0
                     CHECK (inline_ack_pending IN (0, 1));
                 ALTER TABLE messages ADD COLUMN inline_wake_retries INTEGER NOT NULL DEFAULT 0
                     CHECK (inline_wake_retries BETWEEN 0 AND 2);
                 INSERT INTO schema_migrations(version) VALUES (110);",
            ),
            (
                111,
                &format!(
                "CREATE INDEX messages_prune_legacy_advisory_unread
                     ON messages(admitted_at, id)
                     WHERE read_at IS NULL
                       AND {LEGACY_ATTENTION_ADVISORY_MAIL_PREDICATE};
                 INSERT INTO schema_migrations(version) VALUES (111);",
                ),
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, None)?;
            }
        }
        if current < HARNESS_CHECK_SCHEMA_VERSION {
            self.migrate_sql(
                "CREATE TABLE harness_checks (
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
                 ) WITHOUT ROWID;",
                Some(HARNESS_CHECK_SCHEMA_VERSION),
            )?;
        }
        Ok(())
    }
}

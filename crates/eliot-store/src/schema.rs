use super::*;
use eliot_core::ErrorCode;

pub(super) const CURRENT_SCHEMA_VERSION: i64 = PUBLICATION_VERDICT_VERSION;
const HARNESS_CHECK_SCHEMA_VERSION: i64 = 112;
const WORK_TRUTH_VERSION: i64 = 113;
const WORK_TRUTH_INTENT_VERSION: i64 = 114;
const SWITCH_CHECKOUT_VERSION: i64 = 115;
const HANDOFF_BUDGET_VERSION: i64 = 116;
const WORK_TASK_BINDINGS_VERSION: i64 = 117;
const CHECKPOINT_RESTORE_POINTS_VERSION: i64 = 118;
const MODEL_MISMATCH_HOLD_VERSION: i64 = 119;
const REPEAT_FAILURE_ALERTS_VERSION: i64 = 120;
const NATIVE_FOLLOWUP_SCHEMA_VERSION: i64 = 121;
const MUSE_TURN_MODEL_VERSION: i64 = 122;
const AUTH_LOGIN_SCHEMA_VERSION: i64 = 123;
const MAIL_PENDING_WAKE_VERSION: i64 = 124;
const ATTENTION_LOOKUPS_VERSION: i64 = 125;
const MAIL_NOTICE_REVISION_VERSION: i64 = 126;
const CHECKPOINT_RESTORE_INTENT_VERSION: i64 = 127;
const CHECKPOINT_RESTORE_CUSTODY_VERSION: i64 = 128;
const FAILED_CUSTODY_VERSION: i64 = 129;
const CHAT_ARTIFACT_RESUME_VERSION: i64 = 130;
const OWNER_INBOX_LOOKUPS_VERSION: i64 = 131;
const ATTENTION_NATIVE_TURN_ACTIVITY_VERSION: i64 = 132;
const AUTH_LOGIN_UNKNOWN_VERSION: i64 = 133;
const ATTENTION_ENDPOINTS_CUSTODY_VERSION: i64 = 134;
const PROJECT_OVERVIEW_GIT_VERSION: i64 = 135;
const BROKEN_NATIVE_SESSION_VERSION: i64 = 136;
const CHILD_CLEANUP_VERSION: i64 = 137;
const RESTART_DEFERRED_SENDS_VERSION: i64 = 138;
const RESTART_CONTINUATION_BRIEF_VERSION: i64 = 139;
const NEXT_INPUT_CONTEXT_EXPIRY_VERSION: i64 = 140;
const SOURCE_REPLAY_COMPARISON_VERSION: i64 = 141;
const CHILD_DIGEST_ASSIGNMENT_VERSION: i64 = 142;
const OWNER_PROJECTION_LOOKUP_VERSION: i64 = 143;
const AGENT_RESULT_READS_VERSION: i64 = 144;
const FLUENT_READ_REVISIONS_VERSION: i64 = 145;
const DESKTOP_USAGE_LOOKUP_VERSION: i64 = 146;
const SWITCH_CHILD_ID_RESERVATIONS_VERSION: i64 = 147;
const WITHHELD_FRESH_SESSION_VERSION: i64 = 148;
const ORGANIZATION_KEY_INDEX_VERSION: i64 = 149;
const ORGANIZATION_MEMBERSHIP_INDEX_VERSION: i64 = 150;
const PROJECT_CHECK_OBLIGATIONS_VERSION: i64 = 151;
const ASSIGNMENT_USAGE_VERSION: i64 = 152;
const REMOTE_MANAGERS_VERSION: i64 = 153;
const AUTONOMY_OUTCOMES_VERSION: i64 = 154;
const CLEANUP_PATH_CUSTODY_VERSION: i64 = 155;
const ORGANIZATION_CONTENT_SOURCE_VERSION: i64 = 156;
const HANDOFF_READ_INDEX_VERSION: i64 = 157;
const DIAGNOSE_READ_INDEX_VERSION: i64 = 158;
const FIRST_OWNER_MESSAGE_VERSION: i64 = 159;
const OWNER_INBOX_GOAL_STATUS_VERSION: i64 = 160;
const EVENT_PRUNE_COVERAGE_VERSION: i64 = 161;
const ACCEPTED_DEFINITIONS_VERSION: i64 = 162;
const TASK_DEFINITIONS_VERSION: i64 = 163;
const ROUTE_QUALIFICATION_VERSION: i64 = 164;
const TASK_EXECUTION_VERSION: i64 = 165;
const TASK_RUNTIME_INTENT_KIND_VERSION: i64 = 166;
pub(super) const TASK_CONTROL_LOG_VERSION: i64 = 167;
pub(super) const TASK_RUNTIME_SOURCE_FACTS_VERSION: i64 = 168;
const TASK_PROVIDER_RECOVERY_VERSION: i64 = 169;
const TASK_BUDGET_VERSION: i64 = 170;
const TASK_CHECK_RUNS_VERSION: i64 = 171;
const TASK_COUNTER_OBSERVATIONS_AND_ANALYSIS_VERSION: i64 = 172;
const TASK_AUXILIARY_GENERATION_VERSION: i64 = 173;
const TASK_INTEGRATION_STEPS_VERSION: i64 = 174;
const TASK_INTEGRATION_REBUILD_VERSION: i64 = 175;
const TASK_FOLDER_ADMISSION_VERSION: i64 = 176;
const TASK_CHECK_RUN_RECEIPT_VERSION: i64 = 178;
const TASK_FORGE_PUBLICATION_VERSION: i64 = 179;
const TASK_WORKSPACE_CLEANUP_VERSION: i64 = 180;
const TASK_EXTERNAL_CI_RECEIPT_VERSION: i64 = 181;
const SCOPED_CONFIG_VERSION: i64 = 182;
const TRIGGERS_VERSION: i64 = 183;
const TASK_STOP_WIP_VERSION: i64 = 184;
const REMOVE_RUNTIME_TIMERS_VERSION: i64 = 185;
const EXTENSION_CONFIG_VERSION: i64 = 186;
const EXTERNAL_CALL_ID_RETENTION_VERSION: i64 = 187;
const TASK_REMOTE_RUNTIME_VERSION: i64 = 188;
const TASK_REMOTE_FORGE_BINDING_VERSION: i64 = 189;
const TASK_STOP_CALLBACKS_VERSION: i64 = 190;
const DEFINITION_CODEC_VERSION: i64 = 191;
const REPAIR_STRINGIFIED_ROUTES_VERSION: i64 = 192;
const TASK_COUNTER_BUDGET_REMOVAL_VERSION: i64 = 193;
const FIRST_OWNER_MESSAGE_HANDOFF_VERSION: i64 = 194;
const DAEMON_PANIC_EVIDENCE_VERSION: i64 = 195;
const DEFINITIONS_OBJECT_CHECK_VERSION: i64 = 196;
const FIRST_OWNER_MESSAGE_REPIN_VERSION: i64 = 197;
const TASK_ADOPTION_RECEIPT_VERSION: i64 = 198;
const SUPERSEDED_READBACK_SETTLE_VERSION: i64 = 199;
const TASK_PLAN_REPLAY_PROOF_VERSION: i64 = 200;
const TASK_ADOPTION_PENDING_VERSION: i64 = 201;
const EVENT_COMPACTION_COVERAGE_VERSION: i64 = 202;
const EVENT_COMPACTION_KIND_VERSION: i64 = 203;
const CLEANUP_LISTING_INDEX_VERSION: i64 = 204;
const CLEANUP_CORRUPT_ARTIFACT_INDEX_VERSION: i64 = 205;
const AGENT_JOURNAL_CURSOR_VERSION: i64 = 206;
const LEGACY_JOURNAL_READBACK_VERSION: i64 = 207;
const SESSION_USAGE_SUBJECT_VERSION: i64 = 208;
const TASK_MAIL_VERSION: i64 = 209;
const WORKSPACE_VERSION: i64 = 210;
const PUBLICATION_GATE_VERSION: i64 = 211;
const LEGACY_PROJECT_CHECK_EVIDENCE_VERSION: i64 = 212;
const PUBLICATION_REGISTRATION_VERSION: i64 = 213;
const ACCOUNT_ADMISSION_VERSION: i64 = 214;
const PUBLICATION_VERDICT_VERSION: i64 = 215;

pub(super) fn validate_read_only_schema(connection: &Connection) -> Result<i64> {
    let has_versions: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema
                 WHERE type='table' AND name='schema_migrations'
                   AND EXISTS(SELECT 1 FROM pragma_table_info('schema_migrations')
                               WHERE name='version'))",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let version = if has_versions {
        checked_schema_version(connection)
            .map_err(|error| error.with_where("store.open_read_only.schema"))?
    } else {
        0
    };
    if version == 0 {
        return Err(Error::new(
            ErrorCode::InvalidStore,
            "Read-only Store open requires a valid recorded schema version. Select an initialized Store or run its normal migration with a compatible release before retrying."
        ).with_where("store.open_read_only.schema"));
    }
    Ok(version)
}

// Only a verified prefix can drive the ordered migration steps. A missing receipt
// below a later one cannot tell us whether it is safe to replay the earlier SQL.
fn checked_schema_version(connection: &Connection) -> Result<i64> {
    let mut statement = connection
        .prepare(
            "SELECT CASE WHEN typeof(version)='integer' THEN version ELSE 0 END
                  FROM schema_migrations ORDER BY version",
        )
        .map_err(sql_error!())?;
    let mut versions = statement
        .query_map([], |row| row.get::<_, i64>(0))
        .map_err(sql_error!())?;
    let mut current = 0;
    while let Some(version) = versions.next() {
        let version = version.map_err(sql_error!())?;
        if version > CURRENT_SCHEMA_VERSION {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!(
                    "Store schema {version} is newer than this release supports ({CURRENT_SCHEMA_VERSION}). Use a release that supports schema {version} or select a compatible Store backup."
                ),
            ));
        }
        if version <= current {
            return Err(Error::new(
                ErrorCode::InvalidStore,
                "Invalid Store migration receipt. Select a compatible Store backup.",
            ));
        }
        // The migration sequence skips 89 -> 91, 92 -> 94 and 176 -> 178.
        if let Some(missing) = (current + 1..version).find(|v| !matches!(v, 90 | 93 | 177)) {
            // The receipt shape from #1579 can guide recovery, never authorize replay.
            let advice = if missing == NATIVE_FOLLOWUP_SCHEMA_VERSION
                && version == SWITCH_CHILD_ID_RESERVATIONS_VERSION
                && versions
                    .eq((version + 1..=TASK_COUNTER_OBSERVATIONS_AND_ANALYSIS_VERSION).map(Ok))
            {
                "For a confirmed interrupted v172 initialization (#1579) only, follow docs/swarm/implementation/operations.md to run build 9aca9ace9 with --operator-check-store on a private copy. Otherwise restore a complete Store backup."
            } else {
                "Restore a complete Store backup before retrying."
            };
            return Err(Error::new(
                ErrorCode::InvalidStore,
                format!(
                    "Store migration receipt {missing} is missing before version {version}. {advice}"
                ),
            ));
        }
        current = version;
    }
    Ok(current)
}

fn has_restart_continuation_brief_column(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('restart_resume_intents')
                           WHERE name='continuation_brief')",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

impl Store {
    pub const SCHEMA_VERSION: i64 = CURRENT_SCHEMA_VERSION;

    pub const RESTART_CONTINUATION_BRIEF_SCHEMA: i64 = RESTART_CONTINUATION_BRIEF_VERSION;

    pub fn recorded_schema_version(&self) -> Result<i64> {
        self.ensure_committed_reads()?;
        checked_schema_version(&self.connection)
    }

    pub(super) fn migrate(
        &mut self,
        before_migration: impl FnOnce(&Store, i64) -> Result<()>,
    ) -> Result<()> {
        self.connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS schema_migrations (
                     version INTEGER PRIMARY KEY
                 );",
            )
            .map_err(sql_error!())?;
        let current = self.recorded_schema_version()?;
        // Use the same verified receipt prefix for the restore point and the SQL.
        before_migration(self, current)?;
        macro_rules! migrate {
            ($version:ident => $sql:expr $(,)?) => {
                if current < $version {
                    self.migrate_sql($sql, Some($version))?;
                }
            };
        }
        self.migrate_through_42(current)?;
        self.migrate_after_42(current)?;
        migrate!(WORK_TRUTH_VERSION =>
            "CREATE TABLE work_truth_cursor (id INTEGER PRIMARY KEY CHECK(id=1), seq INTEGER NOT NULL);
                 INSERT INTO work_truth_cursor VALUES(1, COALESCE((SELECT seq FROM sqlite_sequence WHERE name='events'), 0));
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
                     updated_at INTEGER NOT NULL,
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
                 CREATE INDEX agent_successors_successor ON agent_successors(successor);",
        );
        migrate!(WORK_TRUTH_INTENT_VERSION =>
            "ALTER TABLE git_checkpoints ADD COLUMN task_command TEXT;
                 CREATE TABLE git_checkpoint_intents (
                     common_dir TEXT PRIMARY KEY,
                     agent INTEGER NOT NULL,
                     generation INTEGER NOT NULL,
                     workspace TEXT NOT NULL,
                     input TEXT NOT NULL,
                     UNIQUE(agent, generation)
                 );",
        );
        for (version, sql) in [
            (
                SWITCH_CHECKOUT_VERSION,
                include_str!("../migrations/switch_checkout_owners.sql"),
            ),
            (
                HANDOFF_BUDGET_VERSION,
                include_str!("../migrations/automatic_handoff_budget.sql"),
            ),
            (
                WORK_TASK_BINDINGS_VERSION,
                include_str!("../migrations/git_work_tasks.sql"),
            ),
            (
                CHECKPOINT_RESTORE_POINTS_VERSION,
                include_str!("../migrations/git_checkpoint_restore_points.sql"),
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, Some(version))?;
            }
        }
        self.migrate_model_mismatch_hold(current)?;
        migrate!(REPEAT_FAILURE_ALERTS_VERSION =>
            include_str!("../migrations/repeat_failure_alerts.sql"),
        );
        migrate!(NATIVE_FOLLOWUP_SCHEMA_VERSION =>
            "ALTER TABLE turns ADD COLUMN native_followup_pending INTEGER NOT NULL DEFAULT 0
                 CHECK (native_followup_pending IN (0, 1));
             ALTER TABLE turns ADD COLUMN native_wake_cancel_reason TEXT;
             ALTER TABLE agents ADD COLUMN native_wake_interrupted_generation INTEGER;",
        );
        migrate!(MUSE_TURN_MODEL_VERSION => include_str!("../migrations/muse_turn_models.sql"));
        if current < AUTH_LOGIN_SCHEMA_VERSION {
            self.migrate_auth_login(AUTH_LOGIN_SCHEMA_VERSION)?;
        }
        migrate!(MAIL_PENDING_WAKE_VERSION =>
            "CREATE INDEX messages_pending_wake ON messages(recipient)
             WHERE read_at IS NULL AND wake = 1;",
        );
        migrate!(ATTENTION_LOOKUPS_VERSION =>
            "CREATE INDEX attention_successful_turns ON turns(agent, completed_at DESC, turn_id DESC)
             WHERE state = 'completed' AND outcome = 'success'
               AND started_at > 0 AND completed_at >= started_at;",
        );
        migrate!(MAIL_NOTICE_REVISION_VERSION =>
            include_str!("../migrations/mail_notice_revision.sql"),
        );
        migrate!(CHECKPOINT_RESTORE_INTENT_VERSION =>
            "CREATE TABLE checkpoint_restore_intents (
                 id TEXT PRIMARY KEY NOT NULL REFERENCES writes(id),
                 workspace TEXT NOT NULL UNIQUE,
                 common_dir TEXT NOT NULL,
                 writer_boot TEXT,
                 applying INTEGER NOT NULL DEFAULT 0,
                 writer_identity TEXT
             );
             CREATE INDEX checkpoint_restore_common_dir
                 ON checkpoint_restore_intents(common_dir);",
        );
        migrate!(CHECKPOINT_RESTORE_CUSTODY_VERSION =>
            "ALTER TABLE checkpoint_restore_intents ADD COLUMN writer_namespace TEXT;
                 ALTER TABLE checkpoint_restore_intents ADD COLUMN custody_error TEXT;",
        );
        if current < FAILED_CUSTODY_VERSION {
            self.migrate_failed_custody(FAILED_CUSTODY_VERSION)?;
        }
        migrate!(CHAT_ARTIFACT_RESUME_VERSION =>
            "UPDATE artifacts AS artifact
                 SET generation = agent.generation,
                     body = json_set(artifact.body, '$.generation', agent.generation)
                 FROM agents AS agent
                 WHERE agent.id = artifact.agent AND agent.chat = 1
                   AND agent.generation > artifact.generation
                   AND agent.workspace = artifact.path
                   AND json_extract(artifact.body, '$.agent') = 'a' || agent.id
                   AND json_extract(artifact.body, '$.path') = agent.workspace
                   AND json_extract(artifact.body, '$.generation') = artifact.generation
                   AND json_extract(artifact.body, '$.kind') = 'other'
                   AND json_extract(artifact.body, '$.purpose') = 'Swarm chat directory'
                   AND json_extract(artifact.body, '$.state') = 'registered';",
        );
        migrate!(OWNER_INBOX_LOOKUPS_VERSION =>
            "CREATE INDEX owner_inbox_resume_failures ON commands(id, updated_at)
                   WHERE verb = 'resume' AND principal = 'owner'
                     AND state IN ('rejected', 'failed');",
        );
        migrate!(ATTENTION_NATIVE_TURN_ACTIVITY_VERSION =>
            "CREATE INDEX attention_native_turn_activity
                 ON events(agent, generation, json_extract(data, '$.turn_id'), seq, ts, source)
                 WHERE native_id IS NOT NULL
                   AND source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                   AND kind IN ('turn.started', 'turn.completed', 'message.completed',
                                'tool.started', 'tool.completed', 'request.opened',
                                'request.resolved', 'request.closed');",
        );
        if current < AUTH_LOGIN_UNKNOWN_VERSION {
            self.migrate_auth_login_unknown(AUTH_LOGIN_UNKNOWN_VERSION)?;
        }
        migrate!(ATTENTION_ENDPOINTS_CUSTODY_VERSION =>
            include_str!("../migrations/attention_endpoints_and_custody.sql"),
        );
        migrate!(PROJECT_OVERVIEW_GIT_VERSION =>
            "CREATE INDEX project_overview_git ON events(agent, generation, seq DESC)
                   WHERE source = 'git' AND kind = 'git.changed';",
        );
        migrate!(BROKEN_NATIVE_SESSION_VERSION =>
            "CREATE TABLE broken_native_sessions (
                    agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                    generation INTEGER NOT NULL,
                    command_id TEXT NOT NULL,
                    recorded_at INTEGER NOT NULL,
                    PRIMARY KEY (agent, generation)
                 );
                 CREATE INDEX broken_native_sessions_recent ON broken_native_sessions(recorded_at DESC);",
        );
        migrate!(CHILD_CLEANUP_VERSION =>
            "CREATE TABLE child_cleanup (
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
                     WHERE state = 'pending' OR (state = 'kept' AND notice_delivered = 0);",
        );
        migrate!(RESTART_DEFERRED_SENDS_VERSION =>
            "CREATE TABLE IF NOT EXISTS restart_deferred_sends (
               command_id TEXT PRIMARY KEY NOT NULL REFERENCES commands(id) ON DELETE CASCADE,
               restart_id TEXT NOT NULL,
               native_scope TEXT NOT NULL,
               native_ref TEXT NOT NULL,
               sealed INTEGER NOT NULL DEFAULT 0 CHECK (sealed IN (0, 1))
             );",
        );
        // An earlier private build recorded 138 before it tracked the seal.
        if !self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('restart_deferred_sends') WHERE name='sealed')",
            [], |row| row.get::<_, bool>(0),
        ).map_err(sql_error!())? {
            self.connection.execute_batch(
                "ALTER TABLE restart_deferred_sends ADD COLUMN sealed INTEGER NOT NULL
                    DEFAULT 0 CHECK (sealed IN (0, 1));",
            ).map_err(sql_error!())?;
        }
        if current < RESTART_CONTINUATION_BRIEF_VERSION {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if !has_restart_continuation_brief_column(&tx)? {
                tx.execute_batch(
                    "ALTER TABLE restart_resume_intents ADD COLUMN continuation_brief INTEGER NOT NULL
                         DEFAULT 0 CHECK (continuation_brief IN (0, 1));",
                )
                .map_err(sql_error!())?;
            }
            tx.execute_batch(
                "UPDATE restart_resume_intents AS r SET continuation_brief=1
                 WHERE continuation_brief=0 AND EXISTS (
                   SELECT 1 FROM commands c JOIN events e
                     ON e.agent=c.target AND e.generation=c.expected_generation
                   WHERE c.id=r.command_id AND e.kind='agent.lost'
                     AND json_extract(e.data,'$.reason')='daemon_restart'
                     AND (json_type(e.data,'$.turn_id') IS 'text'
                          OR json_extract(e.data,'$.previous_state') IN ('busy','waiting'))
                 );",
            )
            .map_err(sql_error!())?;
            tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [RESTART_CONTINUATION_BRIEF_VERSION],
            )
            .map_err(sql_error!())?;
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        migrate!(NEXT_INPUT_CONTEXT_EXPIRY_VERSION =>
            "CREATE INDEX commands_next_input_context_expiry
                 ON commands(json_extract(args, '$.expires_at_ms'))
                 WHERE verb='inject' AND state IN ('accepted','queued')
                   AND target IS NOT NULL AND generation IS NOT NULL AND turn_id IS NULL
                   AND json_extract(args, '$.point')='next_input'
                   AND json_type(args, '$.expires_at_ms')='integer';",
        );
        migrate!(SOURCE_REPLAY_COMPARISON_VERSION =>
            "ALTER TABLE source_state ADD COLUMN last_batch_replay TEXT;",
        );
        migrate!(CHILD_DIGEST_ASSIGNMENT_VERSION =>
            "ALTER TABLE completion_digests ADD COLUMN requested_parent INTEGER;
                 ALTER TABLE completion_digests ADD COLUMN transferred_child INTEGER;
                 ALTER TABLE completion_digests ADD COLUMN transferred_mail_id TEXT;
                 CREATE INDEX completion_digests_wake_mail
                   ON completion_digests(COALESCE(transferred_mail_id, delivered_mail_id))
                   WHERE COALESCE(transferred_mail_id, delivered_mail_id) IS NOT NULL;",
        );
        migrate!(OWNER_PROJECTION_LOOKUP_VERSION =>
            include_str!("../migrations/owner_projection_lookup.sql"),
        );
        migrate!(AGENT_RESULT_READS_VERSION =>
            "CREATE TABLE agent_result_reads (
                     child INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                     generation INTEGER NOT NULL,
                     parent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                     turn_id TEXT NOT NULL,
                     PRIMARY KEY(child,generation)
                 ) WITHOUT ROWID;",
        );
        migrate!(FLUENT_READ_REVISIONS_VERSION =>
            include_str!("../migrations/fluent_read_revisions.sql"),
        );
        if current < DESKTOP_USAGE_LOOKUP_VERSION {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            tx.execute_batch(
                "CREATE INDEX usage_daemon_tool_pairs ON events(
                      agent, generation, json_extract(data, '$.turn_id'),
                      json_extract(data, '$.call_id'), kind, json_extract(data, '$.status'), seq)
                 WHERE source = 'daemon' AND kind IN ('tool.started', 'tool.completed')
                   AND json_extract(data, '$.origin') = 'swarm_mcp'
                   AND json_extract(data, '$.tool') = 'swarm'
                   AND json_type(data, '$.turn_id') = 'text';",
            )
            .map_err(sql_error!())?;
            tx.execute_batch(autonomy::SHELL_COVERING_INDEX)
                .map_err(sql_error!())?;
            usage::context::backfill(&tx)?;
            tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [DESKTOP_USAGE_LOOKUP_VERSION],
            )
            .map_err(sql_error!())?;
            commit_transaction(tx, &self.write_faulted)?;
        }
        self.migrate_after_146(current)?;
        if current < WORKSPACE_VERSION {
            self.migrate_workspaces()?;
        }
        migrate!(PUBLICATION_GATE_VERSION =>
            "UPDATE integration_steps SET outcome='gate_wait'
               WHERE kind='push_main' AND state='planned' AND outcome IS NULL
                 AND EXISTS (SELECT 1 FROM tasks t WHERE t.id=integration_steps.task_id
                   AND t.status='held' AND t.held_reason='gate:merge'
                   AND json_extract(t.gate_wait,'$.subject.step_id')=integration_steps.id)
                 AND NOT EXISTS (SELECT 1 FROM check_runs c WHERE c.task_id=integration_steps.task_id
                   AND json_extract(c.ci_receipt,'$.subject.step_id')=integration_steps.id);
             CREATE INDEX tasks_publication_held ON tasks(id)
                WHERE status='held' AND held_reason GLOB 'integration_*';
             CREATE INDEX events_publication_blocked ON events(json_extract(data,'$.task_id'),seq DESC)
                WHERE kind='task.publication_blocked';
             CREATE INDEX integration_steps_recoverable ON integration_steps(task_id,rev,gen)
                WHERE kind='merge_test' AND state='failed' AND outcome='unexpected';
             CREATE INDEX integration_steps_parked ON integration_steps(common_dir,updated_at,id)
                WHERE kind='push_main' AND state='planned' AND outcome='gate_wait';
             DROP INDEX integration_steps_repo_open;
             CREATE UNIQUE INDEX integration_steps_repo_open ON integration_steps(common_dir)
               WHERE kind<>'cleanup' AND state IN ('planned','sending','unknown')
                 AND NOT (kind='push_main' AND state='planned' AND outcome IS 'gate_wait');",
        );
        // The completion sequence identifies the Inbox item even after event
        // pruning. Apply the same cascade rule to events already missing on upgrade.
        migrate!(LEGACY_PROJECT_CHECK_EVIDENCE_VERSION =>
            "CREATE TABLE project_check_obligations_new (
                 completion_seq INTEGER PRIMARY KEY,
                 agent INTEGER NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                 generation INTEGER NOT NULL,
                 turn_id TEXT NOT NULL,
                 fingerprint TEXT NOT NULL,
                 state TEXT NOT NULL CHECK(state IN ('not_started','checker_started','settled')),
                 outcome TEXT CHECK(outcome IS NULL OR outcome IN ('passed','refused','unknown','stale')),
                 created_at INTEGER NOT NULL,
                 settled_at INTEGER,
                 prune_with_event INTEGER AS (
                     CASE WHEN state='checker_started' OR (state='settled' AND outcome='unknown')
                          THEN NULL ELSE completion_seq END
                 ) VIRTUAL UNIQUE REFERENCES events(seq) ON DELETE CASCADE,
                 UNIQUE(agent,generation,completion_seq)
             ) WITHOUT ROWID;
             INSERT INTO project_check_obligations_new
                 SELECT completion_seq,agent,generation,turn_id,fingerprint,state,outcome,created_at,settled_at
                 FROM project_check_obligations o
                 WHERE state='checker_started' OR (state='settled' AND outcome='unknown')
                    OR EXISTS(SELECT 1 FROM events WHERE seq=o.completion_seq);
             DROP TABLE project_check_obligations;
             ALTER TABLE project_check_obligations_new RENAME TO project_check_obligations;
             CREATE INDEX project_check_obligations_pending
                 ON project_check_obligations(completion_seq)
                 WHERE state='not_started';",
        );
        migrate!(PUBLICATION_REGISTRATION_VERSION =>
            "ALTER TABLE project_registrations ADD COLUMN publication_since INTEGER
                 CHECK (publication_since BETWEEN 1 AND revision);",
        );
        // Earlier releases stored project rotation and manager limits separately
        // from launch intents and their receipts. Preserve every pending launch.
        migrate!(ACCOUNT_ADMISSION_VERSION =>
            "DROP INDEX IF EXISTS launch_intents_fifo;
             DROP TABLE IF EXISTS arbitration_cursor;
             DROP TABLE IF EXISTS manager_budgets;",
        );
        if current < PUBLICATION_VERDICT_VERSION {
            let tx = db!(self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate));
            let now = db!(tx.query_row("SELECT unixepoch()*1000", [], |row| row.get(0)));
            db!(tx.execute_batch(
                "ALTER TABLE tasks ADD COLUMN verdict_workflow_rev INTEGER;
                 ALTER TABLE tasks ADD COLUMN verdict_publication_rev INTEGER;
                 UPDATE tasks AS t SET (verdict_workflow_rev,verdict_publication_rev)=(
                    SELECT json_extract(data,'$.workflow_rev'),json_extract(data,'$.publication_rev')
                    FROM events WHERE kind='task.publication_blocked'
                      AND json_extract(data,'$.task_id')=t.id AND json_extract(data,'$.rev')=t.rev
                      AND json_extract(data,'$.gen')=t.gen
                      AND json_extract(data,'$.reason')=CASE WHEN t.held_reason='blocked:owner_stop'
                          THEN t.held_reason_before ELSE t.held_reason END
                    ORDER BY seq DESC LIMIT 1)
                 WHERE status='held';
                 DROP INDEX events_publication_blocked;"
            ));
            Self::migrate_interrupted_rebuilds_tx(&tx, now)?;
            let retries = {
                let mut stmt = db!(tx.prepare(
                    "UPDATE tasks SET
                       held_reason_before=CASE WHEN held_reason='blocked:owner_stop' THEN 'infra' ELSE held_reason_before END,
                       held_reason=CASE WHEN held_reason='blocked:owner_stop' THEN held_reason ELSE 'infra' END,
                       updated_at=?1
                     WHERE status='held' AND (CASE WHEN held_reason='blocked:owner_stop'
                        THEN held_reason_before ELSE held_reason END) IN
                        ('integration_unexpected','integration_forge_failed','integration_ci_deadline','integration_failed')
                     RETURNING id,rev,held_reason"
                ));
                let rows = db!(stmt.query_map([now], |r| Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?
                ))));
                db!(rows.collect::<rusqlite::Result<Vec<_>>>())
            };
            for (task, rev, reason) in retries {
                task_attempts::schedule_local_retry_tx(
                    &tx,
                    &task,
                    rev,
                    tasks::InfraRetryKind::Integration,
                    now,
                )?;
                tasks::sync_task_wait_tx(&tx, &task, Some(&reason), now)?;
            }
            db!(tx.execute_batch("DROP INDEX integration_steps_recoverable"));
            db!(tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [PUBLICATION_VERDICT_VERSION]
            ));
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        Ok(())
    }

    /// Run one migration in its own immediate transaction. Pass a version
    /// when the batch does not insert its own schema migration row.
    fn migrate_sql(&mut self, sql: &str, version: Option<i64>) -> Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        tx.execute_batch(sql).map_err(sql_error!())?;
        if let Some(version) = version {
            tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [version],
            )
            .map_err(sql_error!())?;
        }
        tx.commit().map_err(sql_error!(@ "COMMIT"))
    }

    fn migrate_workspaces(&mut self) -> Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        // Keep the Agent command FK and its original preparation across switches.
        // Auxiliary Task Attempts can start at generation zero. Their start is
        // already journaled in task_runtime_intents, never in commands.
        tx.execute_batch(
            "CREATE TEMP TABLE old_agent_workspaces AS SELECT * FROM workspaces;
             DROP TABLE workspaces;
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
             INSERT INTO workspaces(id,agent,target_generation,start_command_id,project,repo_path,
                 repo_common_dir,requested_branch,base_ref,base_oid,worktree_path,frozen_setup,
                 phase,setup_index,outcome,updated_at,original_preparation,branch_reservation)
             SELECT 'agent:'||agent,agent,target_generation,start_command_id,project,repo_path,
                 repo_common_dir,requested_branch,base_ref,base_oid,worktree_path,frozen_setup,
                 phase,setup_index,outcome,updated_at,original_preparation,branch_reservation
             FROM old_agent_workspaces;
             DROP TABLE old_agent_workspaces;
             CREATE INDEX workspaces_git_repo ON workspaces(repo_common_dir);
             CREATE INDEX workspaces_start_command ON workspaces(start_command_id);
             CREATE UNIQUE INDEX workspaces_agent_path ON workspaces(worktree_path) WHERE agent IS NOT NULL;
             CREATE UNIQUE INDEX workspaces_live_path ON workspaces(worktree_path) WHERE phase<>'removed';
             CREATE UNIQUE INDEX workspaces_live_branch_reservation
                 ON workspaces(repo_common_dir, requested_branch)
                 WHERE phase <> 'removed' AND branch_reservation = 1;
             ALTER TABLE task_attempt_custody ADD COLUMN workspace_id TEXT REFERENCES workspaces(id)
                 CHECK(workspace_id IS NULL OR workspace_id='task:'||attempt_id);
             INSERT INTO workspaces(id,target_generation,project,repo_path,repo_common_dir,
                 requested_branch,base_ref,base_oid,worktree_path,frozen_setup,phase,
                 outcome,updated_at,process_json,archive_oid)
             SELECT 'task:'||attempt_id,gen,json_extract(workspace_json,'$.project'),
                 json_extract(workspace_json,'$.repo_path'),json_extract(workspace_json,'$.repo_common_dir'),
                 json_extract(workspace_json,'$.requested_branch'),json_extract(workspace_json,'$.base_ref'),
                 json_extract(workspace_json,'$.base_oid'),json_extract(workspace_json,'$.worktree_path'),
                 json_extract(workspace_json,'$.frozen_setup'),
                 CASE workspace_state WHEN 'reserved' THEN 'creating' ELSE workspace_state END,
                 json_object('handoff',json_extract(workspace_json,'$.handoff'),
                             'worktree_identity',json_extract(workspace_json,'$.worktree_identity')),
                 updated_at,workspace_process_json,workspace_archive_oid
             FROM task_attempt_custody WHERE workspace_json IS NOT NULL;
             UPDATE task_attempt_custody SET workspace_id='task:'||attempt_id WHERE workspace_json IS NOT NULL;
             CREATE VIEW task_workspace_readback AS
                 SELECT id, json_object('project',project,'repo_path',repo_path,
                     'repo_common_dir',repo_common_dir,'requested_branch',requested_branch,
                     'base_ref',base_ref,'base_oid',base_oid,'worktree_path',worktree_path,
                     'frozen_setup',json(frozen_setup),'handoff',json_extract(outcome,'$.handoff'),
                     'worktree_identity',json_extract(outcome,'$.worktree_identity')) AS workspace_json,
                     phase='ready' AS workspace_ready,
                     CASE phase WHEN 'creating' THEN 'reserved' ELSE phase END AS workspace_state,
                     process_json AS workspace_process_json,archive_oid AS workspace_archive_oid
                 FROM workspaces WHERE agent IS NULL;"
        ).map_err(sql_error!())?;
        // Compare the same typed projection used by launch and adoption before
        // dropping any custody columns. A partial record rolls back the cutover.
        {
            let mut stmt = db!(tx.prepare(
                "SELECT c.workspace_json,w.workspace_json,
                    c.workspace_ready=coalesce(w.workspace_ready,0)
                    AND c.workspace_state=coalesce(w.workspace_state,'not_reserved')
                    AND c.workspace_process_json IS w.workspace_process_json
                    AND c.workspace_archive_oid IS w.workspace_archive_oid
                 FROM task_attempt_custody c LEFT JOIN task_workspace_readback w ON w.id=c.workspace_id"
            ));
            let mut rows = db!(stmt.query([]));
            while let Some(row) = db!(rows.next()) {
                let invalid = || {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task Workspace migration readback failed",
                    )
                };
                let decode =
                    |column: usize| -> Result<Option<task_attempts::TaskWorkspaceReadback>> {
                        db!(row.get::<_, Option<String>>(column))
                            .as_deref()
                            .map(serde_json::from_str)
                            .transpose()
                            .map_err(|_| invalid())
                    };
                if !db!(row.get::<_, bool>(2)) || decode(0)? != decode(1)? {
                    return Err(invalid());
                }
            }
        }
        tx.execute_batch(
            "ALTER TABLE task_attempt_custody DROP COLUMN workspace_json;
             ALTER TABLE task_attempt_custody DROP COLUMN workspace_ready;
             ALTER TABLE task_attempt_custody DROP COLUMN workspace_state;
             ALTER TABLE task_attempt_custody DROP COLUMN workspace_process_json;
             ALTER TABLE task_attempt_custody DROP COLUMN workspace_archive_oid;
             CREATE VIEW task_custody_with_workspace AS
                 SELECT c.*,w.workspace_json,coalesce(w.workspace_ready,0) AS workspace_ready,
                        coalesce(w.workspace_state,'not_reserved') AS workspace_state,
                        w.workspace_process_json,w.workspace_archive_oid
                 FROM task_attempt_custody c LEFT JOIN task_workspace_readback w ON w.id=c.workspace_id;"
        ).map_err(sql_error!())?;
        // Existing membership views were compiled when all paths belonged
        // to Agents. Task history must never classify a chat or its children.
        db!(tx.execute_batch("DROP VIEW organization_membership_source;"));
        db!(tx.execute_batch(&organization::membership_source()));
        db!(tx.execute_batch(&organization::workspace_triggers()));
        db!(tx.execute(
            "INSERT INTO schema_migrations(version) VALUES (?1)",
            [WORKSPACE_VERSION]
        ));
        commit_transaction(tx, &self.write_faulted)
    }

    fn migrate_task_plan_replay_proof(&mut self) -> Result<()> {
        // Keep the first observed reply of each kind and its original sequence.
        // The removed duplicates are non-destructive compaction: each shares its
        // identity with the surviving first reply, so tombstone every removed
        // sequence in the same transaction. The trigger scan skips proven
        // compaction holes instead of mistaking them for a restore gap.
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS event_compaction_coverage (
                 seq INTEGER PRIMARY KEY
             );",
        )
        .map_err(sql_error!())?;
        crate::event_coverage::record_event_compaction_tx(
            &tx,
            "kind='task.plan_replayed' AND seq NOT IN (
                 SELECT MIN(seq) FROM events WHERE kind='task.plan_replayed'
                 GROUP BY json_extract(data,'$.receipt.plan_pending_id'),
                          json_extract(data,'$.receipt.status'))",
            [],
        )
        .map_err(sql_error!())?;
        tx.execute_batch(
            "DELETE FROM events WHERE kind='task.plan_replayed' AND seq NOT IN (
                 SELECT MIN(seq) FROM events WHERE kind='task.plan_replayed'
                 GROUP BY json_extract(data,'$.receipt.plan_pending_id'),
                          json_extract(data,'$.receipt.status'));
             CREATE UNIQUE INDEX events_task_plan_replay_reply ON events(
                 json_extract(data,'$.receipt.plan_pending_id'),
                 json_extract(data,'$.receipt.status'))
             WHERE kind='task.plan_replayed';",
        )
        .map_err(sql_error!())?;
        tx.execute(
            "INSERT INTO schema_migrations(version) VALUES (?1)",
            [TASK_PLAN_REPLAY_PROOF_VERSION],
        )
        .map_err(sql_error!())?;
        tx.commit().map_err(sql_error!(@ "COMMIT"))
    }

    fn migrate_task_auxiliary_generation(&mut self) -> Result<()> {
        self.connection
            .execute_batch("PRAGMA foreign_keys=OFF;")
            .map_err(sql_error!())?;

        let migration = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            tx.execute_batch(
                "CREATE TABLE task_attempts_new (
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
                 INSERT INTO task_attempts_new (
                     task_id,gen,attempt_id,authorized_rev,role,n,status,budget_charge,
                     native_work,deadline_ms,route_binding_json,created_at,updated_at,independence
                 )
                 SELECT task_id,gen,attempt_id,authorized_rev,role,n,status,budget_charge,
                        native_work,deadline_ms,route_binding_json,created_at,updated_at,independence
                 FROM task_attempts;

                 CREATE TABLE task_attempt_custody_new (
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
                     FOREIGN KEY(task_id, gen, attempt_id)
                         REFERENCES task_attempts(task_id, gen, attempt_id)
                 ) WITHOUT ROWID;
                 INSERT INTO task_attempt_custody_new (
                     task_id,gen,attempt_id,custody_namespace,workspace_json,workspace_ready,
                     workspace_state,workspace_process_json,qualification_binding_json,
                     qualified_executable_json,process_identity_json,native_scope,native_ref,
                     turn_id,turn_start_op_id,turn_start_state,stop_proof_json,
                     workspace_archive_oid,claim_deadline_rearmed,updated_at
                 )
                 SELECT task_id,gen,attempt_id,custody_namespace,workspace_json,workspace_ready,
                        workspace_state,workspace_process_json,qualification_binding_json,
                        qualified_executable_json,process_identity_json,native_scope,native_ref,
                        turn_id,turn_start_op_id,turn_start_state,stop_proof_json,
                        workspace_archive_oid,claim_deadline_rearmed,updated_at
                 FROM task_attempt_custody;

                 CREATE TABLE task_runtime_intents_new (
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
                     budget_unknown_usd INTEGER NOT NULL DEFAULT 0,
                     FOREIGN KEY(task_id, gen, attempt_id)
                         REFERENCES task_attempts(task_id, gen, attempt_id)
                 ) WITHOUT ROWID;
                 INSERT INTO task_runtime_intents_new (
                     op_id,task_id,rev,gen,attempt_id,kind,reason,state,scope_json,created_at,
                     updated_at,credential_digest,source_state,source_cursor,source_last_batch_id,
                     source_last_batch_digest,source_last_batch_first_seq,source_last_batch_last_seq,
                     source_runtime_id,budget_wall_ms,budget_terminal_seq,budget_unknown_usd
                 )
                 SELECT op_id,task_id,rev,gen,attempt_id,kind,reason,state,scope_json,created_at,
                        updated_at,credential_digest,source_state,source_cursor,source_last_batch_id,
                        source_last_batch_digest,source_last_batch_first_seq,source_last_batch_last_seq,
                        source_runtime_id,budget_wall_ms,budget_terminal_seq,budget_unknown_usd
                 FROM task_runtime_intents;

                 DROP TABLE task_runtime_intents;
                 DROP TABLE task_attempt_custody;
                 DROP TABLE task_attempts;
                 ALTER TABLE task_attempts_new RENAME TO task_attempts;
                 ALTER TABLE task_attempt_custody_new RENAME TO task_attempt_custody;
                 ALTER TABLE task_runtime_intents_new RENAME TO task_runtime_intents;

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
                   WHERE credential_digest IS NOT NULL;",
            )
            .map_err(sql_error!())?;

            let has_fk_violation = {
                let mut check = tx
                    .prepare("PRAGMA foreign_key_check")
                    .map_err(sql_error!())?;
                let mut rows = check.query([]).map_err(sql_error!())?;
                rows.next().map_err(sql_error!())?.is_some()
            };
            if has_fk_violation {
                return Err(Error::new(
                    ErrorCode::InvalidStore,
                    "task auxiliary generation migration failed foreign-key check",
                ));
            }
            tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [TASK_AUXILIARY_GENERATION_VERSION],
            )
            .map_err(sql_error!())?;
            tx.commit().map_err(sql_error!(@ "COMMIT"))
        })();

        let restore_foreign_keys = self
            .connection
            .execute_batch("PRAGMA foreign_keys=ON;")
            .map_err(sql_error!());
        match (migration, restore_foreign_keys) {
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }

    // Keep the debug-build migration frames small enough for Windows.
    fn migrate_through_42(&mut self, current: i64) -> Result<()> {
        if current == 0 {
            self.migrate_sql(
                "CREATE TABLE agents (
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
             );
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
                 data TEXT NOT NULL,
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
                 updated_at INTEGER NOT NULL,
                 CHECK((parent_command IS NULL AND link_kind IS NULL AND ordinal IS NULL)
                    OR (parent_command IS NOT NULL AND link_kind IS NOT NULL
                        AND ordinal IS NOT NULL AND ordinal >= 0))
             );
             CREATE INDEX commands_target ON commands(target, created_at);
             CREATE INDEX commands_open ON commands(state)
                 WHERE state IN ('accepted', 'queued', 'dispatched', 'unknown');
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
                 completed_at INTEGER,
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
                 updated_at INTEGER NOT NULL,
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
             );
             INSERT INTO schema_migrations(version) VALUES (1);",
                None,
            )?;
        }
        for (version, sql) in [
            (
                2,
                "ALTER TABLE agents ADD COLUMN profile_snapshot TEXT NOT NULL DEFAULT '{}';
                 ALTER TABLE agents ADD COLUMN native_scope TEXT;
                 ALTER TABLE agents ADD COLUMN native_ref TEXT;
                 ALTER TABLE agents ADD COLUMN effective TEXT;
                 CREATE UNIQUE INDEX agents_native
                     ON agents(native_scope, native_ref)
                     WHERE native_scope IS NOT NULL AND native_ref IS NOT NULL;
                 ALTER TABLE source_state ADD COLUMN gap_id TEXT;
                 ALTER TABLE source_state ADD COLUMN gap_digest BLOB
                     CHECK(gap_digest IS NULL OR length(gap_digest) = 32);
                 ALTER TABLE source_state ADD COLUMN gap_from TEXT;
                 ALTER TABLE source_state ADD COLUMN gap_to TEXT;
                 ALTER TABLE source_state ADD COLUMN gap_seq INTEGER;
                 INSERT INTO schema_migrations(version) VALUES (2);",
            ),
            (
                3,
                "ALTER TABLE agents ADD COLUMN pending TEXT NOT NULL DEFAULT '[]';
                 ALTER TABLE commands ADD COLUMN request_id TEXT;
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
                 INSERT INTO schema_migrations(version) VALUES (3);",
            ),
            (
                4,
                "CREATE TABLE processes (
                     host_boot_id TEXT NOT NULL CHECK(length(host_boot_id) > 0),
                     pid INTEGER NOT NULL CHECK(pid > 0 AND pid <= 4294967295),
                     start_time INTEGER NOT NULL CHECK(start_time >= 0),
                     owner TEXT NOT NULL,
                     role TEXT NOT NULL,
                     state TEXT NOT NULL CHECK(state IN ('running', 'exited', 'unknown')),
                     exit_code INTEGER,
                     updated_at INTEGER NOT NULL,
                     PRIMARY KEY(host_boot_id, pid, start_time),
                     CHECK(exit_code IS NULL OR state = 'exited')
                 );
                 CREATE INDEX processes_owner ON processes(owner, state);
                 INSERT INTO schema_migrations(version) VALUES (4);",
            ),
            (
                5,
                "CREATE TABLE agent_edits (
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
                 INSERT INTO schema_migrations(version) VALUES (5);",
            ),
            (
                6,
                "CREATE TABLE workspaces (
                     agent INTEGER PRIMARY KEY REFERENCES agents(id),
                     target_generation INTEGER NOT NULL CHECK(target_generation > 0),
                     start_command_id TEXT NOT NULL REFERENCES commands(id),
                     project TEXT NOT NULL, repo_path TEXT NOT NULL, repo_common_dir TEXT NOT NULL,
                     requested_branch TEXT NOT NULL, base_ref TEXT, base_oid TEXT NOT NULL,
                     worktree_path TEXT NOT NULL UNIQUE, frozen_setup TEXT NOT NULL,
                     phase TEXT NOT NULL CHECK(phase IN ('creating','setup_ready','setup_running','ready','unknown','failed','removing','removed')),
                     setup_index INTEGER NOT NULL DEFAULT 0 CHECK(setup_index >= 0),
                     outcome TEXT, updated_at INTEGER NOT NULL
                 );
                 INSERT INTO schema_migrations(version) VALUES (6);",
            ),
            (
                7,
                "ALTER TABLE agents ADD COLUMN origin TEXT NOT NULL DEFAULT 'eliot' CHECK(origin IN ('eliot','native','external'));
                 ALTER TABLE agents ADD COLUMN observe_only INTEGER NOT NULL DEFAULT 0
                     CHECK(observe_only IN (0,1) AND (state <> 'unknown' OR observe_only = 1) AND (observe_only = 0 OR token IS NULL));
                 INSERT INTO schema_migrations(version) VALUES (7);",
            ),
            (
                8,
                "ALTER TABLE source_state ADD COLUMN last_handoff_digest BLOB
                     CHECK(last_handoff_digest IS NULL OR length(last_handoff_digest) = 32);
                 ALTER TABLE source_state ADD COLUMN last_handoff TEXT
                     CHECK((last_handoff IS NULL) = (last_handoff_digest IS NULL));
                 INSERT INTO schema_migrations(version) VALUES (8);",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, None)?;
            }
        }
        if current < 9 {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            tx.execute_batch(
                "ALTER TABLE agents ADD COLUMN capacity_generation INTEGER
                     CHECK(capacity_generation IS NULL OR capacity_generation > 0);
                 CREATE INDEX agents_capacity_reserved ON agents(capacity_generation)
                     WHERE capacity_generation IS NOT NULL;",
            )
            .map_err(sql_error!())?;
            capacity::migrate_reservations_tx(&tx)?;
            tx.execute("INSERT INTO schema_migrations(version) VALUES (9)", [])
                .map_err(sql_error!())?;
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        for (version, sql) in [
            (
                10,
                "ALTER TABLE commands ADD COLUMN probe INTEGER NOT NULL DEFAULT 0
                     CHECK(probe IN (0,1));
                 CREATE TABLE provider_holds (
                     scope TEXT PRIMARY KEY CHECK(length(scope) > 0),
                     kind TEXT NOT NULL CHECK(kind IN ('rate_limit','quota','auth','model_removed')),
                     retry_after INTEGER CHECK(retry_after IS NULL OR retry_after >= 0),
                     probe_command TEXT REFERENCES commands(id),
                     state TEXT NOT NULL CHECK(state IN ('held','probing')),
                     updated_at INTEGER NOT NULL,
                     CHECK((state = 'held' AND probe_command IS NULL)
                        OR (state = 'probing' AND probe_command IS NOT NULL))
                 );
                 INSERT INTO schema_migrations(version) VALUES (10);",
            ),
            (
                11,
                "ALTER TABLE events ADD COLUMN subject TEXT;
                 CREATE TABLE rule_state (
                     principal TEXT NOT NULL,
                     rule TEXT NOT NULL,
                     revision INTEGER NOT NULL CHECK(revision >= 0),
                     current_definition TEXT NOT NULL,
                     definition_digest BLOB NOT NULL CHECK(length(definition_digest) = 32),
                     current_cursor INTEGER NOT NULL CHECK(current_cursor >= 0),
                     enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
                     paused_reason TEXT,
                     updated_at INTEGER NOT NULL,
                     PRIMARY KEY(principal, rule)
                 );
                 CREATE INDEX commands_rule_action_window ON commands(created_at)
                     WHERE link_kind = 'rule_action';
                 INSERT INTO schema_migrations(version) VALUES (11);",
            ),
            (
                12,
                "CREATE TABLE timers (
                     principal TEXT NOT NULL,
                     rule TEXT NOT NULL,
                     schedule_revision INTEGER NOT NULL CHECK(schedule_revision > 0),
                     trigger TEXT NOT NULL,
                     anchor INTEGER NOT NULL,
                     last_key INTEGER,
                     next_due_at INTEGER,
                     catch_up TEXT NOT NULL DEFAULT 'none'
                         CHECK(catch_up IN ('latest','none')),
                     PRIMARY KEY(principal, rule),
                     FOREIGN KEY(principal, rule) REFERENCES rule_state(principal, rule)
                         ON DELETE CASCADE
                 );
                 CREATE INDEX timers_due ON timers(next_due_at, principal, rule)
                     WHERE next_due_at IS NOT NULL;
                 INSERT INTO schema_migrations(version) VALUES (12);",
            ),
            (
                13,
                "ALTER TABLE events ADD COLUMN cause TEXT;
                 ALTER TABLE commands ADD COLUMN cause TEXT;
                 ALTER TABLE rule_state ADD COLUMN retiring_revision INTEGER
                     CHECK(retiring_revision IS NULL OR retiring_revision > 0);
                 ALTER TABLE rule_state ADD COLUMN retiring_definition TEXT;
                 ALTER TABLE rule_state ADD COLUMN retiring_cursor INTEGER
                     CHECK(retiring_cursor IS NULL OR retiring_cursor >= 0);
                 ALTER TABLE rule_state ADD COLUMN retire_through INTEGER
                     CHECK(retire_through IS NULL OR retire_through >= 0);
                 INSERT INTO schema_migrations(version) VALUES (13);",
            ),
            (
                14,
                "ALTER TABLE commands ADD COLUMN project_binding TEXT;
                 CREATE TABLE project_registrations (
                     revision INTEGER PRIMARY KEY AUTOINCREMENT,
                     id TEXT NOT NULL UNIQUE,
                     checkout TEXT NOT NULL,
                     repo_common_dir TEXT NOT NULL,
                     profiles TEXT NOT NULL,
                     actions TEXT NOT NULL
                 );
                 CREATE TABLE rule_history_coverage (
                     singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                     pruned_through INTEGER NOT NULL CHECK(pruned_through >= 0)
                 );
                 INSERT INTO rule_history_coverage(singleton, pruned_through)
                     VALUES (1, 0);
                 INSERT INTO schema_migrations(version) VALUES (14);",
            ),
            (
                15,
                "ALTER TABLE project_registrations
                     ADD COLUMN interpreters TEXT NOT NULL DEFAULT '{}';
                 ALTER TABLE project_registrations
                     ADD COLUMN run_env TEXT NOT NULL DEFAULT '[]';
                 INSERT INTO schema_migrations(version) VALUES (15);",
            ),
            (
                16,
                "CREATE INDEX commands_git_fetch_open_repo ON commands(
                     json_extract(args, '$.common_dir')
                 ) WHERE verb = 'git.fetch'
                     AND state IN ('accepted','queued','dispatched','unknown');
                 ALTER TABLE project_registrations ADD COLUMN git TEXT;
                 CREATE INDEX workspaces_git_repo ON workspaces(repo_common_dir);
                 INSERT INTO schema_migrations(version) VALUES (16);",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, None)?;
            }
        }
        if current < 17 {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            capacity::create_store_identity_tx(&tx)?;
            db!(tx.execute("INSERT INTO schema_migrations(version) VALUES (17)", []));
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        for (version, sql) in [
            (
                18,
                "CREATE INDEX commands_unsettled_created ON commands(created_at)
                     WHERE state IN ('accepted', 'queued', 'dispatched', 'unknown');
                 DROP INDEX commands_open;
                 CREATE INDEX processes_owner_identity
                     ON processes(owner, host_boot_id, pid, start_time);
                 INSERT INTO schema_migrations(version) VALUES (18);",
            ),
            (
                19,
                "CREATE TABLE goals (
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
                     updated_at INTEGER NOT NULL,
                     PRIMARY KEY(agent, mode, generation, revision, round_key)
                 );
                 INSERT INTO schema_migrations(version) VALUES (19);",
            ),
            (
                20,
                "ALTER TABLE goal_markers
                     ADD COLUMN round_key_kind TEXT NOT NULL DEFAULT 'idle'
                     CHECK(round_key_kind IN ('idle', 'slot'));
                 INSERT INTO schema_migrations(version) VALUES (20);",
            ),
            (
                21,
                "CREATE TABLE messages (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     delivery_id TEXT NOT NULL UNIQUE,
                     sender TEXT NOT NULL, sender_generation INTEGER,
                     recipient INTEGER NOT NULL, recipient_generation INTEGER NOT NULL,
                     thread TEXT, reply_to_delivery TEXT,
                     mode TEXT NOT NULL, text TEXT NOT NULL, content_digest BLOB NOT NULL,
                     admitted_at INTEGER NOT NULL, presented_at INTEGER,
                     presentation_command TEXT, read_at INTEGER
                 );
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
                 INSERT INTO schema_migrations(version) VALUES (21);",
            ),
            (
                22,
                "CREATE INDEX messages_prune_acked ON messages(read_at, delivery_id)
                     WHERE read_at IS NOT NULL;
                 INSERT INTO schema_migrations(version) VALUES (22);",
            ),
            (
                23,
                "ALTER TABLE agents ADD COLUMN parent INTEGER REFERENCES agents(id);
                 ALTER TABLE agents ADD COLUMN root INTEGER REFERENCES agents(id);
                 ALTER TABLE agents ADD COLUMN depth INTEGER NOT NULL DEFAULT 0
                     CHECK(depth >= 0);
                 ALTER TABLE agents ADD COLUMN control TEXT NOT NULL DEFAULT 'self'
                     CHECK(control IN ('self', 'tree', 'project'));
                 UPDATE agents SET root = id WHERE root IS NULL;
                 ALTER TABLE commands ADD COLUMN selector TEXT;
                 CREATE INDEX agents_parent ON agents(parent);
                 CREATE INDEX agents_root ON agents(root);
                 INSERT INTO schema_migrations(version) VALUES (23);",
            ),
            (
                24,
                "CREATE TABLE claims (
                     agent INTEGER NOT NULL, generation INTEGER NOT NULL, glob TEXT NOT NULL,
                     note TEXT, expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL,
                     PRIMARY KEY(agent,generation,glob)
                 );
                 CREATE INDEX claims_expiry ON claims(expires_at);
                 INSERT INTO schema_migrations(version) VALUES (24);",
            ),
            (
                25,
                "CREATE TABLE owned_exits (
                     agent INTEGER NOT NULL, generation INTEGER NOT NULL,
                     proven_at INTEGER NOT NULL,
                     PRIMARY KEY(agent, generation)
                 );
                 INSERT INTO schema_migrations(version) VALUES (25);",
            ),
            (
                26,
                "CREATE TABLE native_child_registrations (
                     producer INTEGER NOT NULL REFERENCES agents(id),
                     producer_generation INTEGER NOT NULL CHECK(producer_generation > 0),
                     parent INTEGER NOT NULL REFERENCES agents(id),
                     parent_generation INTEGER NOT NULL CHECK(parent_generation > 0),
                     registration_id TEXT NOT NULL,
                     child INTEGER NOT NULL UNIQUE REFERENCES agents(id),
                     request TEXT NOT NULL, ack TEXT NOT NULL,
                     PRIMARY KEY(parent, parent_generation, registration_id)
                 );
                 INSERT INTO schema_migrations(version) VALUES (26);",
            ),
            (
                27,
                "ALTER TABLE turns ADD COLUMN usage TEXT;
                 INSERT INTO schema_migrations(version) VALUES (27);",
            ),
            (
                28,
                "CREATE INDEX commands_context_pending ON commands(
                     target, generation, json_extract(args, '$.point'), turn_id, created_at
                 ) WHERE verb = 'inject' AND state IN ('accepted', 'queued');
                 INSERT INTO schema_migrations(version) VALUES (28);",
            ),
            (
                29,
                "ALTER TABLE turns ADD COLUMN outcome TEXT
                     CHECK(outcome IS NULL OR outcome IN ('success','failure','interrupted','unknown'));
                 ALTER TABLE turns ADD COLUMN native_status TEXT
                     CHECK(native_status IS NULL OR length(native_status) > 0);
                 INSERT INTO schema_migrations(version) VALUES (29);",
            ),
            (
                30,
                "CREATE INDEX native_children_producer ON native_child_registrations(producer, producer_generation, child);
                 CREATE INDEX turns_native_activity ON turns(agent, generation, state, COALESCE(completed_at, started_at, 0));
                 CREATE INDEX events_native_progress_time ON events(agent, generation, ts DESC)
                     WHERE native_id IS NOT NULL AND source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                     AND kind IN ('turn.started', 'turn.completed', 'message.completed',
                                  'tool.started', 'tool.completed', 'request.opened', 'request.resolved', 'request.closed');
                 CREATE INDEX events_git_progress_time ON events(agent, generation, ts DESC)
                     WHERE source = 'git' AND kind = 'file.changed';
                 ALTER TABLE agents ADD COLUMN native_child_revision INTEGER NOT NULL DEFAULT 0
                     CHECK(typeof(native_child_revision) = 'integer' AND native_child_revision >= 0);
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
                 INSERT INTO schema_migrations(version) VALUES (30);",
            ),
            (
                31,
                "CREATE INDEX agents_list_state ON agents(state, id);
                 CREATE INDEX agents_list_project ON agents(project, id);
                 CREATE INDEX agents_list_harness ON agents(harness, id);
                 CREATE INDEX agents_list_parent ON agents(parent, id);
                 CREATE INDEX agents_list_root ON agents(root, id);
                 INSERT INTO schema_migrations(version) VALUES (31);",
            ),
            (
                32,
                "CREATE TABLE attention_wakes (
                     recipient INTEGER NOT NULL REFERENCES agents(id),
                     thread TEXT NOT NULL,
                     woken_at INTEGER NOT NULL,
                     PRIMARY KEY(recipient, thread)
                 );
                 CREATE INDEX attention_wakes_thread ON attention_wakes(thread);
                 INSERT INTO schema_migrations(version) VALUES (32);",
            ),
            (
                33,
                "CREATE TABLE session_usage (
                     agent INTEGER NOT NULL REFERENCES agents(id),
                     generation INTEGER NOT NULL CHECK(generation > 0),
                     snapshot TEXT NOT NULL,
                     observed_at INTEGER NOT NULL CHECK(observed_at >= 0),
                     PRIMARY KEY(agent, generation)
                 );
                 INSERT INTO schema_migrations(version) VALUES (33);",
            ),
            (
                34,
                "CREATE TABLE agent_config (
                     agent INTEGER NOT NULL REFERENCES agents(id),
                     generation INTEGER NOT NULL CHECK(generation > 0),
                     revision INTEGER NOT NULL CHECK(revision > 0),
                     requested TEXT NOT NULL,
                     effective TEXT NOT NULL,
                     application TEXT NOT NULL CHECK(application = 'next_turn'),
                     command_id TEXT NOT NULL UNIQUE REFERENCES commands(id),
                     created_at INTEGER NOT NULL,
                     PRIMARY KEY(agent, generation, revision)
                 );
                 CREATE INDEX agent_config_command ON agent_config(command_id);
                 ALTER TABLE commands ADD COLUMN config_revision INTEGER NOT NULL DEFAULT 0
                     CHECK(typeof(config_revision) = 'integer' AND config_revision >= 0);
                 ALTER TABLE turns ADD COLUMN config_revision INTEGER NOT NULL DEFAULT 0
                     CHECK(typeof(config_revision) = 'integer' AND config_revision >= 0);
                 INSERT INTO schema_migrations(version) VALUES (34);",
            ),
            (
                35,
                "ALTER TABLE agent_config ADD COLUMN provenance TEXT NOT NULL DEFAULT 'configure'
                     CHECK(provenance IN ('configure', 'inherited_from'));
                 INSERT INTO schema_migrations(version) VALUES (35);",
            ),
            (
                36,
                "ALTER TABLE agents ADD COLUMN profile_inherited INTEGER NOT NULL DEFAULT 0
                     CHECK(profile_inherited IN (0, 1));
                 INSERT INTO schema_migrations(version) VALUES (36);",
            ),
            (
                37,
                "CREATE TABLE completion_digests (
                     id TEXT PRIMARY KEY,
                     parent INTEGER NOT NULL REFERENCES agents(id),
                     mode TEXT NOT NULL CHECK(mode IN ('all', 'any')),
                     commands TEXT NOT NULL,
                     turns TEXT NOT NULL,
                     requester TEXT NOT NULL,
                     created_at INTEGER NOT NULL,
                     delivered_mail_id TEXT,
                     delivered_at INTEGER,
                     payload_digest BLOB NOT NULL,
                     hidden TEXT NOT NULL
                 );
                 CREATE INDEX completion_digests_pending
                     ON completion_digests(delivered_at, created_at);
                 INSERT INTO schema_migrations(version) VALUES (37);",
            ),
            (
                38,
                "CREATE TABLE inference_clients (
                     client_id TEXT PRIMARY KEY, current_version INTEGER NOT NULL,
                     current_hash TEXT NOT NULL, current_file TEXT NOT NULL, pending_version INTEGER, pending_hash TEXT, pending_file TEXT,
                     previous_version INTEGER, previous_hash TEXT,
                     rotation_seq INTEGER NOT NULL DEFAULT 0, pending_proven INTEGER NOT NULL DEFAULT 0,
                     last_admission_seq INTEGER NOT NULL DEFAULT 0);
                 CREATE TABLE inference_calls (
                     id TEXT PRIMARY KEY REFERENCES writes(id), client_id TEXT NOT NULL REFERENCES inference_clients(client_id),
                     admission_seq INTEGER NOT NULL, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                     request TEXT NOT NULL, route TEXT NOT NULL, result_sha256 TEXT, result_bytes INTEGER,
                     cleanup_complete INTEGER NOT NULL DEFAULT 0, native_session_id TEXT, native_turns INTEGER,
                     cancel_id TEXT REFERENCES writes(id), release_id TEXT REFERENCES writes(id),
                     UNIQUE(client_id, admission_seq));
                 CREATE INDEX inference_client_calls ON inference_calls(client_id, admission_seq);
                 INSERT INTO schema_migrations(version) VALUES (38);",
            ),
            (
                39,
                "ALTER TABLE inference_clients ADD COLUMN last_write_seq INTEGER NOT NULL DEFAULT 0 CHECK(last_write_seq>=0);
                 ALTER TABLE inference_clients ADD COLUMN retain_after_seq INTEGER NOT NULL DEFAULT 0 CHECK(retain_after_seq>=0);
                 ALTER TABLE inference_clients ADD COLUMN write_retain_after_seq INTEGER NOT NULL DEFAULT 0 CHECK(write_retain_after_seq>=0);
                 ALTER TABLE inference_clients ADD COLUMN previous_file TEXT;
                 ALTER TABLE inference_clients ADD COLUMN previous_retirement_id TEXT;
                 ALTER TABLE inference_clients ADD COLUMN previous_retirement_complete INTEGER NOT NULL DEFAULT 0;
                 ALTER TABLE inference_clients ADD COLUMN previous_read_call_id TEXT;
                 ALTER TABLE inference_clients ADD COLUMN previous_release_proven INTEGER NOT NULL DEFAULT 0;
                 ALTER TABLE inference_clients ADD COLUMN previous_restarted INTEGER NOT NULL DEFAULT 0;
                 ALTER TABLE writes ADD COLUMN inference_seq INTEGER CHECK(inference_seq>0);
                 WITH ranked AS (
                     SELECT id,ROW_NUMBER() OVER (PARTITION BY principal ORDER BY created_at,id) AS seq
                     FROM writes WHERE substr(principal,1,17)='memory_inference:'
                 ) UPDATE writes SET inference_seq=(SELECT seq FROM ranked WHERE ranked.id=writes.id)
                   WHERE id IN (SELECT id FROM ranked);
                 UPDATE inference_clients SET last_write_seq=COALESCE((
                     SELECT MAX(inference_seq) FROM writes WHERE principal='memory_inference:'||client_id),0);
                 UPDATE inference_clients SET previous_file=(
                     SELECT json_extract(result,'$.credential_file') FROM writes
                     WHERE principal='owner' AND method IN ('inference.client.install','inference.client.rotate')
                       AND json_extract(result,'$.client_id')=inference_clients.client_id
                       AND json_extract(result,'$.token_version')=inference_clients.previous_version
                     ORDER BY created_at DESC,id DESC LIMIT 1)
                   WHERE previous_version IS NOT NULL;
                 CREATE UNIQUE INDEX inference_write_inventory ON writes(principal,inference_seq) WHERE inference_seq IS NOT NULL;
                 INSERT INTO schema_migrations(version) VALUES (39);",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, None)?;
            }
        }
        if current < 40 {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            tx.execute_batch(
                "ALTER TABLE inference_clients ADD COLUMN expired_id_through_ms INTEGER NOT NULL DEFAULT -1 CHECK(expired_id_through_ms>=-1);"
            ).map_err(sql_error!())?;
            // A v39 retention receipt records the clock used for its pruning.
            // Preserve the greatest surviving observation across an upgrade,
            // including when the wall clock has already moved backward.
            tx.execute(
                "UPDATE inference_clients SET expired_id_through_ms=MAX(-1,COALESCE((
                    SELECT MAX(created_at) FROM writes
                    WHERE principal='memory_inference:'||client_id AND method='inference.retention.advance'
                 ),0)-?1-1)",
                [RETRY_WINDOW_MS],
            ).map_err(sql_error!())?;
            db!(tx.execute("INSERT INTO schema_migrations(version) VALUES (40)", []));
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        for (version, sql) in [
            (
                41,
                "CREATE TABLE settings_history (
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
                 INSERT INTO schema_migrations(version) VALUES (41);",
            ),
            (
                42,
                "ALTER TABLE agents ADD COLUMN profile_choice TEXT;
                 CREATE INDEX commands_assignment ON commands(json_extract(args,'$.assignment.key'))
                     WHERE verb='launch';
                 INSERT INTO schema_migrations(version) VALUES (42);",
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, None)?;
            }
        }
        Ok(())
    }

    fn migrate_after_42(&mut self, current: i64) -> Result<()> {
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

    fn migrate_model_mismatch_hold(&mut self, current: i64) -> Result<()> {
        if current < MODEL_MISMATCH_HOLD_VERSION {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            tx.execute_batch(&format!(
                "CREATE TABLE provider_holds_new (
                     scope TEXT PRIMARY KEY CHECK(length(scope) > 0),
                     kind TEXT NOT NULL CHECK(kind IN ('rate_limit','quota','auth','model_removed','model_mismatch')),
                     retry_after INTEGER CHECK(retry_after IS NULL OR retry_after >= 0),
                     probe_command TEXT REFERENCES commands(id),
                     state TEXT NOT NULL CHECK(state IN ('held','probing')),
                     updated_at INTEGER NOT NULL,
                     next_probe_at INTEGER CHECK(next_probe_at IS NULL OR next_probe_at >= 0),
                     probe_attempts INTEGER NOT NULL DEFAULT 0 CHECK(probe_attempts >= 0),
                     probe_profile TEXT CHECK(probe_profile IS NULL OR length(probe_profile) > 0),
                     held_since INTEGER NOT NULL DEFAULT 0 CHECK(held_since >= 0),
                     automatic_probes INTEGER NOT NULL DEFAULT 0 CHECK(automatic_probes BETWEEN 0 AND {}),
                     probe_outcome_unknown INTEGER NOT NULL DEFAULT 0 CHECK(probe_outcome_unknown IN (0,1)),
                     attention_notified INTEGER NOT NULL DEFAULT 0 CHECK(attention_notified IN (0,1)),
                     source TEXT,
                     CHECK((state = 'held' AND probe_command IS NULL)
                        OR (state = 'probing' AND probe_command IS NOT NULL))
                 );
                 INSERT INTO provider_holds_new
                 SELECT scope,kind,retry_after,probe_command,state,updated_at,next_probe_at,
                        probe_attempts,probe_profile,held_since,automatic_probes,
                        probe_outcome_unknown,attention_notified,source
                 FROM provider_holds;
                 DROP TABLE provider_holds;
                 ALTER TABLE provider_holds_new RENAME TO provider_holds;
                 CREATE INDEX provider_holds_probe_due ON provider_holds(next_probe_at, scope)
                     WHERE next_probe_at IS NOT NULL;
                 CREATE INDEX provider_holds_reset_due ON provider_holds(retry_after, scope)
                     WHERE retry_after IS NOT NULL AND state = 'held'
                       AND kind IN ('rate_limit','quota');",
                core::MAX_AUTOMATIC_PROVIDER_PROBES,
            )).map_err(sql_error!())?;
            tx.execute_batch(autonomy::PROVIDER_HOLD_AGE_INDEX)
                .map_err(sql_error!())?;
            tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [MODEL_MISMATCH_HOLD_VERSION],
            )
            .map_err(sql_error!())?;
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        Ok(())
    }

    fn migrate_after_146(&mut self, current: i64) -> Result<()> {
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

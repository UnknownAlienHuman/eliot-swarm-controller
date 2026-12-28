use crate::*;
use eliot_core::ErrorCode;

mod after_146;
mod after_42;
mod rebuilds;
mod through_42;

const CURRENT_SCHEMA_VERSION: i64 = TASK_INTENT_TASK_SCOPE_VERSION;
const HARNESS_CHECK_SCHEMA_VERSION: i64 = 112;
const WORK_TRUTH_VERSION: i64 = 113;
const WORK_TRUTH_INTENT_VERSION: i64 = 114;
const SWITCH_CHECKOUT_VERSION: i64 = 115;
const HANDOFF_BUDGET_VERSION: i64 = 116;
const WORK_TASK_BINDINGS_VERSION: i64 = 117;
const CHECKPOINT_RESTORE_POINTS_VERSION: i64 = 118;
const MODEL_MISMATCH_HOLD_VERSION: i64 = 119;
const GOAL_ALERT_EPOCH_VERSION: i64 = 120;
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
const RETIRED_VERSION_142: i64 = 142;
const OWNER_PROJECTION_LOOKUP_VERSION: i64 = 143;
const RETIRED_VERSION_144: i64 = 144;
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
pub(crate) const TASK_CONTROL_LOG_VERSION: i64 = 167;
pub(crate) const TASK_RUNTIME_SOURCE_FACTS_VERSION: i64 = 168;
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
const WRITE_EFFECT_VERSION: i64 = 216;
const OWNER_DECISION_BATCHES_VERSION: i64 = 217;
const UNSENT_PUBLICATION_RETRY_VERSION: i64 = 218;
const TASK_AUTH_WAIT_VERSION: i64 = 219;
const DROP_PROJECT_CHECKS_VERSION: i64 = 220;
const SCOPED_ARTIFACT_VERSION: i64 = 221;
const TYPED_ARTIFACT_SCRATCH_VERSION: i64 = 222;
const DROP_CHILD_WAITS_VERSION: i64 = 223;
const PROBE_COUNT_CAP_REMOVAL_VERSION: i64 = 224;
const TASK_WAITS_VERSION: i64 = 225;
const CONTROLLER_FACTS_VERSION: i64 = 226;
const TASK_RUNTIME_FIRST_START_INDEX_VERSION: i64 = 227;
const TASK_DETECTOR_STEER_TURN_VERSION: i64 = 228;
const GIT_PUBLICATION_REGISTRATION_WAIT_VERSION: i64 = 229;
const GIT_RESOURCE_DEADLINE_INDEX_VERSION: i64 = 230;
const BACKGROUND_WAKE_PRUNE_DEADLINE_VERSION: i64 = 231;
const TASK_INSTANCE_START_RECEIPT_VERSION: i64 = 232;
const PROJECT_OWNER_POLICY_VERSION: i64 = 233;
const TASK_CHECKPOINT_STEP_VERSION: i64 = 234;
const TASK_PATHS_VERSION: i64 = 235;
const DROP_RETIRED_TABLES_VERSION: i64 = 236;
const TASK_BUDGET_CHARGED_SCOPE_VERSION: i64 = 237;
const TASK_INTENT_TASK_SCOPE_VERSION: i64 = 238;

pub(crate) fn validate_read_only_schema(connection: &Connection) -> Result<i64> {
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

    pub(crate) fn migrate(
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
            "ALTER TABLE git_checkpoints ADD COLUMN task_command TEXT;",
        );
        for (version, sql) in [
            (
                SWITCH_CHECKOUT_VERSION,
                include_str!("../../migrations/switch_checkout_owners.sql"),
            ),
            (
                HANDOFF_BUDGET_VERSION,
                include_str!("../../migrations/automatic_handoff_budget.sql"),
            ),
            (
                WORK_TASK_BINDINGS_VERSION,
                include_str!("../../migrations/git_work_tasks.sql"),
            ),
            (
                CHECKPOINT_RESTORE_POINTS_VERSION,
                include_str!("../../migrations/git_checkpoint_restore_points.sql"),
            ),
        ] {
            if current < version {
                self.migrate_sql(sql, Some(version))?;
            }
        }
        self.migrate_model_mismatch_hold(current)?;
        // SQLite has no DROP COLUMN IF EXISTS. Keep the same column through 235
        // even when an upgrade stops and resumes between migrations.
        migrate!(GOAL_ALERT_EPOCH_VERSION =>
            "ALTER TABLE goals ADD COLUMN repeat_alert_epoch INTEGER NOT NULL DEFAULT 0;",
        );
        migrate!(NATIVE_FOLLOWUP_SCHEMA_VERSION =>
            "ALTER TABLE turns ADD COLUMN native_followup_pending INTEGER NOT NULL DEFAULT 0
                 CHECK (native_followup_pending IN (0, 1));
             ALTER TABLE turns ADD COLUMN native_wake_cancel_reason TEXT;
             ALTER TABLE agents ADD COLUMN native_wake_interrupted_generation INTEGER;",
        );
        migrate!(MUSE_TURN_MODEL_VERSION => include_str!("../../migrations/muse_turn_models.sql"));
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
            include_str!("../../migrations/mail_notice_revision.sql"),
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
            include_str!("../../migrations/attention_endpoints_and_custody.sql"),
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
        migrate!(RETIRED_VERSION_142 => "");
        migrate!(OWNER_PROJECTION_LOOKUP_VERSION =>
            include_str!("../../migrations/owner_projection_lookup.sql"),
        );
        migrate!(RETIRED_VERSION_144 => "");
        migrate!(FLUENT_READ_REVISIONS_VERSION =>
            include_str!("../../migrations/fluent_read_revisions.sql"),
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
            Self::retry_unsent_publications_tx(&tx, now)?;
            db!(tx.execute_batch("DROP INDEX integration_steps_recoverable"));
            db!(tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [PUBLICATION_VERDICT_VERSION]
            ));
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        // Decode old receipt shapes once. Ordinary commands and mail fan-out
        // share the admission ID. Inference owns its own expiry policy.
        migrate!(WRITE_EFFECT_VERSION =>
            "ALTER TABLE writes ADD COLUMN effect_id TEXT;
             ALTER TABLE writes ADD COLUMN settled_at INTEGER;
             UPDATE writes SET effect_id=COALESCE(CASE
                 WHEN method='owner.decide' THEN json_extract(result,'$.Action.id')
                 WHEN method='launch.enqueue' THEN json_extract(result,'$.command_id')
                 WHEN method='agent.delete' THEN json_extract(result,'$.__eliot_agent_delete.binding.cleanup.request.id')
                 END, id),
               settled_at=CASE
                 WHEN method='var.set.pending' THEN NULL
                 WHEN method='goal.round' AND json_extract(result,'$.outcome')='Running' THEN NULL
                 WHEN method='checkpoint.restore' AND CASE WHEN NOT json_valid(result) THEN 1
                     ELSE json_type(result)='null' OR json_extract(result,'$.Err.code') IS 'unknown' END THEN NULL
                 WHEN method='agent.delete' AND json_extract(result,'$.__eliot_agent_delete.state')='pending' THEN NULL
                 WHEN method='cleanup.apply_all' THEN CASE WHEN json_extract(result,'$.state') IS NOT 'running'
                     THEN COALESCE(json_extract(result,'$.finished_at'),created_at) END
                 ELSE created_at END
               WHERE method NOT LIKE 'inference.%';
             CREATE INDEX writes_pending_effect ON writes(effect_id) WHERE settled_at IS NULL;
             CREATE INDEX messages_unread_effect ON messages(substr(delivery_id,1,instr(delivery_id,'/')-1))
                 WHERE read_at IS NULL;",
        );
        // An existing queue is authoritative even when empty. Retiring a
        // batch leaves its original pending marker in the receipt.
        migrate!(OWNER_DECISION_BATCHES_VERSION =>
            "CREATE TEMP TABLE legacy_owner_batches AS
                 SELECT id FROM writes
                 WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema
                                   WHERE type='table' AND name='owner_decision_batches')
                   AND principal='owner' AND method='owner.decide.bulk'
                   AND json_extract(result,'$.pending')=1 AND json_type(result,'$.decisions')='array';
             CREATE TABLE IF NOT EXISTS owner_decision_batches (
                 id TEXT PRIMARY KEY REFERENCES writes(id) ON DELETE CASCADE
             ) WITHOUT ROWID;
             INSERT INTO owner_decision_batches(id) SELECT id FROM legacy_owner_batches;
             DROP TABLE legacy_owner_batches;
             DROP INDEX IF EXISTS pending_owner_batches;",
        );
        if current < UNSENT_PUBLICATION_RETRY_VERSION {
            let tx = db!(self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate));
            // Upgrades from before 215 already converted these holds above.
            if current >= PUBLICATION_VERDICT_VERSION {
                let now = db!(tx.query_row("SELECT unixepoch()*1000", [], |row| row.get(0)));
                Self::retry_unsent_publications_tx(&tx, now)?;
            }
            db!(tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [UNSENT_PUBLICATION_RETRY_VERSION]
            ));
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        // An offline open can precede restart recovery by any number of opens.
        // Defer route selection until custody and dispatched commands settle.
        if current < TASK_AUTH_WAIT_VERSION {
            self.migrate_sql(
                &format!(
                    "ALTER TABLE schema_migrations ADD COLUMN recovery_pending INTEGER NOT NULL DEFAULT 0;
                     INSERT INTO schema_migrations(version,recovery_pending)
                     SELECT {TASK_AUTH_WAIT_VERSION}, EXISTS(
                         SELECT 1 FROM tasks WHERE status='held' AND
                           (CASE WHEN held_reason='blocked:owner_stop'
                             THEN held_reason_before ELSE held_reason END)='auth_required');"
                ),
                None,
            )?;
        }
        // The subquery loses SQLite's JSON subtype. Restore it at json_set
        // so both empty and mixed batches decode as arrays.
        migrate!(DROP_PROJECT_CHECKS_VERSION =>
            "DELETE FROM owner_inbox_snoozes WHERE kind='project_check';
             UPDATE messages SET owner_wait_closed_at=unixepoch()*1000
               WHERE recipient=0 AND owner_wait_closed_at IS NULL
                 AND thread GLOB 'project-check:agent:*';
             DELETE FROM owner_decision_batches WHERE id IN (
                 SELECT id FROM writes WHERE principal='owner' AND method='owner.decide.bulk'
                   AND json_array_length(result,'$.decisions')>0
                   AND NOT EXISTS (SELECT 1 FROM json_each(writes.result,'$.decisions')
                                   WHERE json_extract(value,'$.item.kind') IS NOT 'project_check'));
             UPDATE writes SET result=json_set(result,'$.decisions',json(COALESCE((
                 SELECT json_group_array(json(value) ORDER BY key)
                 FROM json_each(writes.result,'$.decisions')
                 WHERE json_extract(value,'$.item.kind') IS NOT 'project_check'), '[]')))
               WHERE principal='owner' AND method='owner.decide.bulk'
                 AND EXISTS (SELECT 1 FROM json_each(writes.result,'$.decisions')
                             WHERE json_extract(value,'$.item.kind')='project_check');
             DROP TABLE project_check_obligations;",
        );
        // Readers have no Agent row. Rebuild for SQLite versions before
        // 3.53, retaining rowids used by reconciliation and listing cursors.
        migrate!(SCOPED_ARTIFACT_VERSION =>
            &format!(
                "CREATE TABLE artifacts_scoped (
                     id TEXT PRIMARY KEY,
                     agent INTEGER REFERENCES agents(id),
                     generation INTEGER NOT NULL,
                     path TEXT NOT NULL UNIQUE,
                     body TEXT NOT NULL,
                     seq INTEGER NOT NULL DEFAULT 0,
                     custody_namespace TEXT
                 );
                 INSERT INTO artifacts_scoped(rowid,id,agent,generation,path,body,seq,custody_namespace)
                     SELECT rowid,id,agent,generation,path,body,seq,custody_namespace FROM artifacts;
                 DROP TABLE artifacts;
                 ALTER TABLE artifacts_scoped RENAME TO artifacts;
                 CREATE INDEX artifacts_owner ON artifacts(agent,generation);
                 CREATE INDEX artifacts_unknown_agent ON artifacts(agent)
                     WHERE json_valid(body) AND json_extract(body,'$.state')='unknown';
                 CREATE INDEX artifacts_ledger_state ON artifacts(json_extract(body,'$.state'))
                     WHERE json_valid(body);
                 {}
                 {}",
                after_146::ARTIFACT_LISTING_SQL,
                after_146::ARTIFACT_CORRUPT_SQL,
            )
        );

        // Version 221 already made agent nullable and backfilled Git resources.
        // Extend the ledger in place, preserving its rows, indexes and cursors.
        migrate!(TYPED_ARTIFACT_SCRATCH_VERSION =>
            "ALTER TABLE artifacts ADD COLUMN scratch TEXT CHECK (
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
             );
             CREATE UNIQUE INDEX artifacts_scratch_active ON artifacts(scratch)
                 WHERE scratch IS NOT NULL AND cleanup_state <> 'removed';"
        );
        migrate!(DROP_CHILD_WAITS_VERSION =>
            "DROP TABLE IF EXISTS completion_digests;
             DROP TABLE IF EXISTS agent_wakes;",
        );
        // Automatic probes are no longer capped: keep the count, drop its
        // upper bound so claims past the old ceiling can still be recorded.
        // Legacy rows saturated at the old ceiling could lack a deadline;
        // restore one at the capped backoff for those rows only. Holds that
        // deliberately have no deadline (e.g. a released Task trial) stay
        // paused, and the live PROBE_DUE predicate requires a deadline.
        migrate!(PROBE_COUNT_CAP_REMOVAL_VERSION =>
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
             UPDATE provider_holds
             SET next_probe_at = updated_at + 1800000
             WHERE state='held' AND probe_command IS NULL AND task_probe_op IS NULL
               AND probe_outcome_unknown=0 AND retry_after IS NULL AND next_probe_at IS NULL
               AND kind IN ('rate_limit','quota','outage','breaker')
               AND automatic_probes >= 6
               AND (task_only=1 OR probe_profile IS NOT NULL);
             CREATE INDEX provider_holds_probe_due ON provider_holds(next_probe_at,scope)
                 WHERE next_probe_at IS NOT NULL;
             CREATE INDEX provider_holds_reset_due ON provider_holds(retry_after,scope)
                 WHERE retry_after IS NOT NULL AND state='held' AND kind IN ('rate_limit','quota');
             CREATE INDEX provider_holds_mapped_scope ON provider_holds(mapped_scope)
                 WHERE mapped_scope IS NOT NULL;
             CREATE INDEX autonomy_fleet_provider_hold_age ON provider_holds(held_since,scope)
                 WHERE state IN ('held','probing');
             CREATE INDEX provider_holds_task_probe ON provider_holds(task_probe_op)
                 WHERE task_probe_op IS NOT NULL;",
        );
        if current < TASK_WAITS_VERSION {
            let tx = db!(self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate));
            let now = db!(tx.query_row("SELECT unixepoch()*1000", [], |row| row.get(0)));
            tasks::migrate_task_waits_tx(&tx, now)?;
            db!(tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [TASK_WAITS_VERSION]
            ));
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        migrate!(CONTROLLER_FACTS_VERSION => include_str!("../../migrations/controller_facts.sql"));
        // Cleanup reads closed Starts, not just pending or credentialed intents.
        migrate!(TASK_RUNTIME_FIRST_START_INDEX_VERSION =>
            "CREATE INDEX task_runtime_intents_first_start
             ON task_runtime_intents(task_id,gen,attempt_id,created_at,rev,op_id)
             WHERE kind='start';");
        // Old applied rows do not prove which native turn received the steer.
        migrate!(TASK_DETECTOR_STEER_TURN_VERSION =>
            "ALTER TABLE task_detector_steers ADD COLUMN applied_turn_id TEXT
             CHECK (applied_turn_id IS NULL OR (state='applied' AND length(applied_turn_id)>0));");
        migrate!(GIT_PUBLICATION_REGISTRATION_WAIT_VERSION =>
            "CREATE INDEX artifacts_git_publication_registration
             ON artifacts(json_extract(body,'$.parked_project'))
             WHERE agent IS NULL AND json_valid(body) AND json_extract(body,'$.kind')='remote_branch'
               AND cleanup_state='retained' AND json_extract(body,'$.parked')='publication_registration';");
        // Index the local deadline candidates, not eligibility. The existing
        // queries still recheck release, custody and per-repository exclusion.
        migrate!(GIT_RESOURCE_DEADLINE_INDEX_VERSION =>
            "CREATE INDEX artifacts_git_resource_deadline
             ON artifacts(agent,COALESCE(json_extract(body,'$.due_at'),0))
             WHERE agent IS NULL AND json_valid(body)
               AND cleanup_state IN ('planned','live','removing','retained')
               AND json_extract(body,'$.reference') IS NOT NULL
               AND json_extract(body,'$.parked') IS NULL;");
        // Unlike the autonomy window, expiry also covers unknown deliveries.
        migrate!(BACKGROUND_WAKE_PRUNE_DEADLINE_VERSION =>
            "CREATE INDEX background_process_wakes_prune
             ON background_process_wakes(settled_at,id)
             WHERE state IN ('delivered','expired','stale','cancelled','failed','unknown')
               AND settled_at IS NOT NULL;");
        migrate!(TASK_INSTANCE_START_RECEIPT_VERSION =>
            "ALTER TABLE task_runtime_intents ADD COLUMN instance_binding TEXT
             CHECK (instance_binding IS NULL OR (kind='start' AND json_valid(instance_binding)));
             ALTER TABLE task_runtime_intents ADD COLUMN instance_drained INTEGER NOT NULL DEFAULT 0
             CHECK (instance_drained=0 OR (instance_drained=1 AND instance_binding IS NOT NULL));
             CREATE INDEX task_instance_drained ON task_runtime_intents(task_id,gen,op_id)
             WHERE instance_drained=1;");
        migrate!(PROJECT_OWNER_POLICY_VERSION =>
            "CREATE TABLE project_owner_policy (
                 project TEXT NOT NULL,
                 decision_id TEXT NOT NULL,
                 revision INTEGER NOT NULL CHECK(revision > 0),
                 registration_revision INTEGER NOT NULL CHECK(registration_revision > 0),
                 recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms > 0),
                 document TEXT NOT NULL,
                 words TEXT NOT NULL,
                 PRIMARY KEY(project,decision_id,revision)
             ) WITHOUT ROWID;");
        migrate!(TASK_CHECKPOINT_STEP_VERSION => include_str!("../../migrations/task_checkpoint_step.sql"));
        migrate!(TASK_PATHS_VERSION =>
            "CREATE TABLE task_paths (
                 repository TEXT NOT NULL,
                 path TEXT NOT NULL,
                 task_id TEXT NOT NULL REFERENCES tasks(id),
                 peer TEXT NOT NULL DEFAULT '',
                 PRIMARY KEY(repository,path,peer,task_id)
             ) WITHOUT ROWID;");
        migrate!(DROP_RETIRED_TABLES_VERSION =>
            "DROP TRIGGER IF EXISTS repeat_failure_goal_replaced;
             DROP TRIGGER IF EXISTS repeat_failure_goal_closed;
             DROP TRIGGER IF EXISTS repeat_failure_agent_ended;
             DROP TABLE IF EXISTS repeat_failure_alerts;
             ALTER TABLE goals DROP COLUMN repeat_alert_epoch;
             DROP INDEX IF EXISTS commands_rule_action_window;
             DROP INDEX IF EXISTS owner_inbox_timer_events;
             DROP TABLE IF EXISTS rule_once_keys;
             DROP TABLE IF EXISTS rule_key_usage;
             DROP TABLE IF EXISTS timers;
             DROP TABLE IF EXISTS rule_state;
             DROP TABLE IF EXISTS paused_assignment_timers;
             DROP TABLE IF EXISTS assignment_waits;
             DROP TABLE IF EXISTS git_checkpoint_intents;
             DROP TABLE IF EXISTS agent_result_reads;");
        // The Attempt usage read charges wall time per Attempt. Scope its
        // budget receipt lookup to the Attempt instead of scanning every
        // Task's receipts through the kind index.
        migrate!(TASK_BUDGET_CHARGED_SCOPE_VERSION =>
            "CREATE INDEX events_task_budget_charged
             ON events(json_extract(data,'$.scope.task'),json_extract(data,'$.scope.gen'),
               json_extract(data,'$.scope.attempt_id'))
             WHERE kind='task.budget_charged';");
        // Stop, wait and budget reads address one Task. Seek its intents
        // instead of scanning every Task's rows through the state index.
        migrate!(TASK_INTENT_TASK_SCOPE_VERSION =>
            "CREATE INDEX task_runtime_intents_task_scope
             ON task_runtime_intents(task_id,gen,attempt_id);");
        Ok(())
    }

    /// Consume the migration receipt in the same transaction as the waits and
    /// Hold events. A failed restart rolls back the whole conversion.
    pub(crate) fn finish_recovery_migrations_tx(
        tx: &Transaction<'_>,
        now: i64,
        events: &mut Vec<Event>,
    ) -> Result<()> {
        if db!(tx.execute(
            "UPDATE schema_migrations SET recovery_pending=0
             WHERE version=?1 AND recovery_pending=1",
            [TASK_AUTH_WAIT_VERSION],
        )) == 0
        {
            return Ok(());
        }
        // A later Owner pause changes Attempt timestamps but not Start receipts.
        let waits = {
            let mut statement = db!(tx.prepare(
                "SELECT t.id,a.route_binding_json,COALESCE((
                         SELECT MAX(i.updated_at) FROM task_runtime_intents i
                         WHERE i.attempt_id=a.attempt_id AND i.task_id=t.id AND i.gen=t.gen
                           AND i.rev=t.rev AND i.kind='start' AND i.state='refused'
                     ),a.updated_at)
                 FROM tasks t LEFT JOIN task_attempts a
                   ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
                   AND a.gen=t.gen AND a.authorized_rev=t.rev AND a.role='executor'
                   AND ((a.status='lost' AND a.native_work='confirmed_absent')
                     OR (a.status='parked' AND a.native_work='observed'))
                 WHERE t.status='held' AND (CASE WHEN t.held_reason='blocked:owner_stop'
                   THEN t.held_reason_before ELSE t.held_reason END)='auth_required'"
            ));
            let rows = db!(statement.query_map([], |row| Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<i64>>(2)?,
            ))));
            db!(rows.collect::<rusqlite::Result<Vec<_>>>())
        };
        for (task, raw, refused_at) in waits {
            let (reason, scope) = if let Some((route, refused_at)) = raw
                .as_deref()
                .and_then(|s| serde_json::from_str::<core::AcceptedRouteBinding>(s).ok())
                .zip(refused_at)
            {
                let scope = auth_login::recover_task_auth_scope_tx(
                    tx, &task, &route, refused_at, now, events,
                )?;
                ("provider", scope)
            } else {
                (core::TaskBlocker::Access.reason(), None)
            };
            let active: String = db!(tx.query_row(
                "UPDATE tasks SET
                    held_reason=CASE WHEN held_reason='blocked:owner_stop' THEN held_reason ELSE ?2 END,
                    held_reason_before=CASE WHEN held_reason='blocked:owner_stop' THEN ?2 ELSE held_reason_before END,
                    provider_wait_scope=?3,updated_at=?4
                 WHERE id=?1 AND status='held' AND (CASE WHEN held_reason='blocked:owner_stop'
                   THEN held_reason_before ELSE held_reason END)='auth_required'
                 RETURNING held_reason",
                params![task, reason, scope, now],
                |row| row.get(0)
            ));
            tasks::sync_task_wait_tx(
                tx,
                &task,
                (active != "provider").then_some(active.as_str()),
                now,
            )?;
        }
        Ok(())
    }

    fn retry_unsent_publications_tx(tx: &Transaction<'_>, now: i64) -> Result<()> {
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
            task_attempts::retain_infra_failure_tx(
                tx,
                &task,
                rev,
                tasks::InfraRetryKind::Integration,
                now,
            )?;
            tasks::sync_task_wait_tx(tx, &task, Some(&reason), now)?;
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
        if version == Some(DROP_CHILD_WAITS_VERSION)
            && tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='completion_digests')",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql_error!())?
        {
            // Keep service mail attributed to Swarm after removing the lookup
            // that distinguished legacy deliveries from actual Owner mail.
            tx.execute_batch(
                "UPDATE messages SET sender='swarm'
                 WHERE sender='owner' AND delivery_id IN (
                     SELECT delivered_mail_id FROM completion_digests
                     WHERE id=substr(delivered_mail_id, 1, instr(delivered_mail_id, '/')-1)
                 );",
            )
            .map_err(sql_error!())?;
        }
        tx.execute_batch(sql).map_err(sql_error!())?;
        if version == Some(CONTROLLER_FACTS_VERSION) {
            let mut evidence = db!(tx.prepare(
                "SELECT kind,seq,data FROM events WHERE source='daemon' AND kind IN (
                   'task.done','task.step_merged','task.cancelled','task.integration_cancel_applied',
                   'task.verdict_recorded','task.gate_rejected') ORDER BY seq"
            ));
            let mut rows = db!(evidence.query([]));
            while let Some(row) = db!(rows.next()) {
                crate::tasks::record_manager_evidence_tx(
                    &tx,
                    &db!(row.get::<_, String>(0)),
                    db!(row.get(1)),
                    &decode_json(&db!(row.get::<_, String>(2)))?,
                )?;
            }
        }
        if version == Some(SCOPED_ARTIFACT_VERSION) {
            crate::cleanup::backfill_task_remote_resources_tx(&tx)?;
            crate::task_integration::retire_legacy_remote_steps_tx(&tx)?;
        }
        if let Some(version) = version {
            tx.execute(
                "INSERT INTO schema_migrations(version) VALUES (?1)",
                [version],
            )
            .map_err(sql_error!())?;
        }
        tx.commit().map_err(sql_error!(@ "COMMIT"))
    }
}

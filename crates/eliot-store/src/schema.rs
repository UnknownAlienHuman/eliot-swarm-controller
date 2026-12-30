use crate::*;
use eliot_core::ErrorCode;

const BASE: i64 = 238;
// Append one SQL batch per version, starting at BASE + 1. Never edit a shipped step.
const UPGRADES: &[&str] = &[
    // 239: retain checkpoint tips Swarm pushed as remote branches so the
    // ordinary Git resource cleanup deletes finished Task branches.
    // Checkpoint-only, superseded-generation and cancelled branches were
    // never recorded, while the Task cleanup removed only the local branch.
    // One row per latest proven push of each branch, whatever the Task
    // status is; a row becomes due only after the end with no open
    // executor Attempt. Just before the origin delete the remover checks
    // the exact tip against main and the archive, and archives it first
    // when nothing holds it; the Task cleanup archives only the last
    // Workspace tip. A transient failure keeps its bounded retry, foreign
    // tips stay, and a record without delete authority only waits for the
    // origin read. A match with an
    // existing ref makes no record, and that branch is not removed.
    "INSERT INTO artifacts(id, generation, path, body, seq)
     SELECT 'git:remote_branch:' || s.id,
            json_extract(s.input,'$.scope.gen'),
            'git:remote_branch:' || s.id,
            json_object('kind','remote_branch','state','live','op_id',s.id,
              'task',json_extract(s.input,'$.scope.task'),
              'gen',json_extract(s.input,'$.scope.gen'),
              'reference',json_extract(s.input,'$.workspace.head_ref'),
              'repository_id',NULL,
              'repo',json_extract(s.transport,'$.canonical_checkout'),
              'common',json_extract(s.transport,'$.common_dir'),
              'oid',s.new_oid,'pr',NULL),
            (SELECT COALESCE(MAX(seq),0) FROM artifacts) + ROW_NUMBER() OVER (ORDER BY s.updated_at, s.id)
     FROM integration_steps s
     WHERE s.kind='checkpoint_branch' AND s.state='done' AND s.outcome='checkpoint_published'
       AND s.new_oid=s.observed_oid
       AND json_extract(s.admissions,'$.phase') IN ('released','published_retained')
       AND json_extract(s.admissions,'$.observed_tip')=s.new_oid
       AND NOT EXISTS (SELECT 1 FROM integration_steps newer
             WHERE newer.kind='checkpoint_branch' AND newer.state='done'
               AND newer.outcome='checkpoint_published'
               AND json_extract(newer.input,'$.scope.task')=json_extract(s.input,'$.scope.task')
               AND json_extract(newer.input,'$.scope.gen')=json_extract(s.input,'$.scope.gen')
               AND json_extract(newer.input,'$.workspace.head_ref')=json_extract(s.input,'$.workspace.head_ref')
               AND (newer.updated_at > s.updated_at OR (newer.updated_at=s.updated_at AND newer.id > s.id)))
       AND NOT EXISTS (SELECT 1 FROM artifacts a WHERE a.agent IS NULL AND json_valid(a.body)
             AND json_extract(a.body,'$.kind')='remote_branch'
             AND json_extract(a.body,'$.op_id')=s.id)
     ON CONFLICT(id) DO NOTHING;",
    // 240: an interrupted ACL change still needs the previous release's recovery.
    "CREATE TEMP TABLE checkout_recovery (
         pending INTEGER CONSTRAINT recover_checkout_permissions_before_upgrade CHECK (pending = 0)
     );
     INSERT INTO checkout_recovery SELECT EXISTS(
         SELECT 1 FROM workspaces WHERE json_type(outcome, '$.removal_write_guard') IS NOT NULL
     );
     DROP TABLE temp.checkout_recovery;
     DROP TABLE goal_check_history;
     DROP TABLE route_qualifications;",
    // 241: the four remaining writerless tables of backlog 3.4. A retained
    // row in three of them is live evidence (an unresolved restore fence, a
    // burned Goal round, a compaction tombstone), so refuse the upgrade with
    // the step 240 guard shape instead of dropping it silently. Restore
    // points are only settle candidates for those intents; with no intent
    // rows the proof is inert, so their rows go with the table.
    "CREATE TEMP TABLE dead_table_rows (
         pending INTEGER CONSTRAINT refuse_unsettled_dead_tables CHECK (pending = 0)
     );
     INSERT INTO dead_table_rows SELECT EXISTS(SELECT 1 FROM checkpoint_restore_intents)
         OR EXISTS(SELECT 1 FROM goal_markers)
         OR EXISTS(SELECT 1 FROM event_compaction_coverage);
     DROP TABLE temp.dead_table_rows;
     DROP TABLE checkpoint_restore_intents;
     DROP TABLE git_checkpoint_restore_points;
     DROP TABLE goal_markers;
     DROP TABLE event_compaction_coverage;",
    // 242: remove the retired fetch index and unused inference state.
    "DROP INDEX commands_git_fetch_open_repo;
     DROP INDEX inference_write_inventory;
     DROP TABLE inference_calls;
     DROP TABLE inference_clients;
     ALTER TABLE writes DROP COLUMN inference_seq;",
    // 243: Task commands and their receipts are committed together in SQLite.
    "DROP INDEX task_admissions_control_pending;
     DROP INDEX task_admissions_control_seq;
     ALTER TABLE task_admissions DROP COLUMN control_record;
     ALTER TABLE task_admissions DROP COLUMN control_hash;
     ALTER TABLE task_admissions DROP COLUMN control_seq;
     ALTER TABLE task_adoption_receipts DROP COLUMN claim_input_json;",
    // 244: retain the old Git reads on the Agent row, then remove their writers' tables.
    "DROP TRIGGER switch_child_id_commands;
     DROP TRIGGER switch_child_id_writes;
     DROP TABLE switch_child_id_reservations;
     DROP TABLE switch_checkout_owners;
     DROP TABLE automatic_handoff_budgets;
     INSERT OR IGNORE INTO agent_successors(agent,generation,successor)
        SELECT h.agent,h.generation,h.successor_agent FROM handoff_task_lineages h
        JOIN agents a ON a.id=h.agent AND a.generation=h.generation
        WHERE h.successor_agent IS NOT NULL;
     DROP TABLE handoff_task_lineages;
     CREATE INDEX agent_switch_history ON commands(created_at) WHERE verb='switch';
     DROP TABLE work_truth_cursor;
     ALTER TABLE agents ADD COLUMN legacy_work TEXT CHECK (legacy_work IS NULL OR json_valid(legacy_work));
     UPDATE agents SET legacy_work = json_object(
         'checkpoints', (SELECT json_group_array(json_object(
             'generation',generation,'state',state,'trigger',coalesce(trigger,''),'turn_id',turn_id,
             'head',head,'checkpoint_ref',checkpoint_ref,'oid',oid,'paths',json(paths),
             'paths_truncated',json(iif(paths_truncated,'true','false')),
             'withheld',json(withheld),'withheld_truncated',json(iif(withheld_truncated,'true','false')),
             'session_end_pending',session_end_pending,'error',error,'at',updated_at
         )) FROM git_checkpoints WHERE agent=agents.id),
         'tasks', (SELECT json_group_array(json_object(
             'generation',generation,'task_command',task_command,'task_ref',task_ref,
             'principal',principal,'updated_at',updated_at
         )) FROM git_work_tasks WHERE agent=agents.id)
     ) WHERE EXISTS(SELECT 1 FROM git_checkpoints WHERE agent=agents.id)
        OR EXISTS(SELECT 1 FROM git_work_tasks WHERE agent=agents.id);
     DROP TRIGGER git_work_task_revision_insert;
     DROP TRIGGER git_work_task_revision_binding;
     DROP TRIGGER git_work_task_revision_delete;
     DROP TABLE git_work_task_revisions;
     DROP TABLE git_work_tasks;
     DROP TABLE git_checkpoints;",
    // 245: keep publication references, not directory inventory.
    "DROP TABLE child_cleanup;
     CREATE TABLE git_resources (
       id TEXT PRIMARY KEY, generation INTEGER NOT NULL, path TEXT NOT NULL, body TEXT NOT NULL,
       seq INTEGER NOT NULL UNIQUE, cleanup_state TEXT AS (json_extract(body,'$.state')) VIRTUAL
     );
     INSERT INTO git_resources(id,generation,path,body,seq)
       SELECT id,generation,path,body,seq FROM artifacts
       WHERE agent IS NULL AND json_valid(body) AND json_extract(body,'$.reference') IS NOT NULL;
     DROP TABLE artifacts;
     DROP TABLE cleanup_plans;
     DROP INDEX pending_cleanup_applies;
     DELETE FROM writes WHERE method IN ('cleanup.apply','cleanup.apply_all','artifact.register','artifact.reconcile');",
    include_str!("../migrations/246.sql"),
    // 247: read context directly from the retained session events.
    "DROP TABLE usage_context_observations;
     CREATE INDEX events_session_usage ON events(agent,generation) WHERE kind='session.usage';",
    include_str!("../migrations/248.sql"),
    // 249: replace Task runtime intents and custody with Agent-backed state.
    include_str!("../migrations/249.sql"),
    include_str!("../migrations/250.sql"),
    // 251: unknown command and turn outcomes are terminal interruptions.
    include_str!("../migrations/251.sql"),
    // 252: the automatic-handoff poll looks up the two provider refusal
    // kinds on an Agent's latest turn. Without an index for those kinds it
    // walked the Agent's whole event history through events_agent, for
    // every candidate Agent, every five seconds.
    "CREATE INDEX events_handoff_refusals ON events(agent, generation, seq)
     WHERE kind IN ('provider.response_withheld', 'provider.cyber_policy_refused');",
];

pub(super) fn validate_read_only_schema(connection: &Connection) -> Result<()> {
    checked_schema_version(connection)
        .map(|_| ())
        .map_err(|error| error.with_where("store.open_read_only.schema"))
}

// An existing database is never an initialization target, even with no receipts.
pub(super) fn checked_schema_version(connection: &Connection) -> Result<i64> {
    let has_versions: bool = db!(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema
            WHERE type='table' AND name='schema_migrations'
              AND EXISTS(SELECT 1 FROM pragma_table_info('schema_migrations') WHERE name='version'))",
        [], |row| row.get(0),
    ));
    let mut current = 0;
    if has_versions {
        let mut statement = db!(connection.prepare(
            "SELECT CASE WHEN typeof(version)='integer' THEN version ELSE 0 END
             FROM schema_migrations ORDER BY version",
        ));
        let versions = db!(statement.query_map([], |row| row.get::<_, i64>(0)));
        for version in versions {
            let version = db!(version);
            if version > Store::SCHEMA_VERSION {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    format!(
                        "Store schema {version} is newer than this release supports ({}). Use a release that supports schema {version} or select a compatible Store backup.",
                        Store::SCHEMA_VERSION
                    ),
                ));
            }
            // These numbers were never assigned. A gap elsewhere is not permission to replay.
            if version <= current || (current + 1..version).any(|v| !matches!(v, 90 | 93 | 177)) {
                return Err(Error::new(
                    ErrorCode::InvalidStore,
                    format!(
                        "Invalid Store migration receipts at version {version}. Restore a complete backup; use 2acf2671 for older Stores."
                    ),
                ));
            }
            current = version;
        }
    }
    if current < BASE {
        return Err(Error::new(
            ErrorCode::InvalidStore,
            format!(
                "Store schema {current} is below the supported minimum {BASE}. Upgrade with release 2acf2671 before retrying, or restore a compatible backup."
            ),
        ));
    }
    // The old offline probe could finish DDL but leave recovery for its daemon.
    if db!(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE recovery_pending<>0)",
        [],
        |row| row.get::<_, bool>(0),
    )) {
        return Err(Error::new(
            ErrorCode::InvalidStore,
            "Store upgrade has pending recovery. Finish startup with release 2acf2671 before retrying.",
        ));
    }
    Ok(current)
}

fn initialize_base(conn: &Connection) -> Result<()> {
    // Use exactly the same platform-specific path keys as the organization reads.
    db!(conn.execute_batch(&format!(
        include_str!("../migrations/238.sql"),
        checkout = organization::checkout_key_sql("checkout"),
        common = organization::checkout_key_sql("repo_common_dir"),
        group = organization::organization_group(),
    )));
    db!(conn.execute(
        "INSERT INTO store_identity(singleton,id,since_seq) VALUES(1,?1,0)",
        [Ulid::generate().to_string()],
    ));
    Ok(())
}

pub struct LegacyTaskProcess {
    pub custody_namespace: String,
    pub task_id: String,
    pub attempt_id: String,
    pub generation: i64,
    pub pid: u32,
    pub start_time: u64,
}

impl Store {
    pub const SCHEMA_VERSION: i64 = BASE + UPGRADES.len() as i64;

    /// Read before 249 drops Task custody. A stopping Attempt can still own a writer.
    pub fn legacy_task_processes(&self) -> Result<Vec<LegacyTaskProcess>> {
        let mut statement = db!(self.connection.prepare(
            "SELECT c.custody_namespace, a.task_id, a.attempt_id, a.gen,
                    json_extract(c.process_identity_json, '$.pid'),
                    json_extract(c.process_identity_json, '$.start_time')
             FROM task_attempt_custody c JOIN task_attempts a USING(task_id,gen,attempt_id)
             WHERE c.process_identity_json IS NOT NULL AND c.stop_proof_json IS NULL"
        ));
        let rows = db!(statement.query_map([], |row| Ok(LegacyTaskProcess {
            custody_namespace: row.get(0)?,
            task_id: row.get(1)?,
            attempt_id: row.get(2)?,
            generation: row.get(3)?,
            pid: row.get(4)?,
            start_time: row.get::<_, i64>(5)? as u64,
        })));
        Ok(db!(rows.collect::<rusqlite::Result<_>>()))
    }

    pub(super) fn migrate(&mut self, current: i64) -> Result<()> {
        if current == 0 {
            let tx = db!(self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate));
            initialize_base(&tx)?;
            commit_transaction(tx, &self.write_faulted)?;
        }
        for (version, sql) in (BASE + 1..).zip(UPGRADES) {
            if version > current {
                let tx = db!(self
                    .connection
                    .transaction_with_behavior(TransactionBehavior::Immediate));
                db!(tx.execute_batch(&sql.replace("{group}", &organization::organization_group())));
                db!(tx.execute(
                    "INSERT INTO schema_migrations(version) VALUES (?1)",
                    [version]
                ));
                commit_transaction(tx, &self.write_faulted)?;
            }
        }
        Ok(())
    }
}

#[test]
fn upgrade_reads_running_and_stopping_task_processes_without_exit_proof() {
    crate::store_regression_tests::register_test_harness_metadata();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgrade.db");
    let mut conn = Connection::open(&path).unwrap();
    let tx = conn.transaction().unwrap();
    initialize_base(&tx).unwrap();
    tx.commit().unwrap();
    conn.execute_batch(
        "INSERT INTO tasks(id,rev,status,request,scope,kind,mode,review,depends,budget_root_id,
            creation_workflow_rev,attempts_left,wall_left_ms,counters,created_at,updated_at)
         VALUES ('t',1,'running','task','[]','report','direct',0,'[]','t',1,1,0,'{}',1,1);
         INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,budget_charge,
            native_work,deadline_ms,route_binding_json,created_at,updated_at)
         SELECT 't',n,status,1,'executor',n,status,'spent','observed',0,'{}',1,1
         FROM (SELECT 1 n,'running' status UNION ALL SELECT 2,'stopping' UNION ALL SELECT 3,'stopped');
         INSERT INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,
            process_identity_json,stop_proof_json,updated_at)
         SELECT task_id,gen,attempt_id,'ns',json_object('pid',10+gen,'start_time',20+gen),
                CASE WHEN status='stopped' THEN '{}' END,1 FROM task_attempts;"
    ).unwrap();
    let request =
        core::SubmitCommand::submit("chat".into(), None, "launch", json!({"text":"resume me"}));
    conn.execute("INSERT INTO writes(id,principal,method,payload_digest,result,created_at)
        VALUES('chat','owner','launch.enqueue',x'00',json_object('id','chat','state','queued','project',''),2)",[]).unwrap();
    conn.execute(
        "INSERT INTO launch_intents(id,project,request,owner_automation) VALUES('chat','',?1,1)",
        [encode_json(&request).unwrap()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO provider_holds(scope,kind,state,updated_at,retry_after)
        VALUES('profile:held','rate_limit','held',1,?1)",
        [i64::MAX],
    )
    .unwrap();
    drop(conn);
    let store = Store::open_with_observer(
        &path,
        |_| {},
        |store, version| {
            assert_eq!(version, BASE);
            let mut processes = store.legacy_task_processes()?;
            processes.sort_by_key(|p| p.generation);
            let rows: Vec<_> = processes
                .iter()
                .map(|p| (p.attempt_id.as_str(), p.pid, p.start_time))
                .collect();
            assert_eq!(rows, [("running", 11, 21), ("stopping", 12, 22)]);
            Ok(())
        },
    )
    .unwrap();
    let (intent, restored) = store.pending_launch("chat").unwrap().unwrap();
    assert!(intent.metadata.owner_automation);
    assert_eq!(restored.args, request.args);
    let page = store.list_provider_holds(None, 10).unwrap();
    assert_eq!(page.holds[0].retry_at, Some(i64::MAX));
}

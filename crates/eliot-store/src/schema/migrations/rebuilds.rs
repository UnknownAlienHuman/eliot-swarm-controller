use super::*;

impl Store {
    pub(super) fn migrate_workspaces(&mut self) -> Result<()> {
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

    pub(super) fn migrate_task_plan_replay_proof(&mut self) -> Result<()> {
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

    pub(super) fn migrate_task_auxiliary_generation(&mut self) -> Result<()> {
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

    pub(super) fn migrate_model_mismatch_hold(&mut self, current: i64) -> Result<()> {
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
}

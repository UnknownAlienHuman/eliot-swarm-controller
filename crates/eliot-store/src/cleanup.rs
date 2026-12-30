//! Finished Runtime and workspace queries and Git publication references.
use super::*;
use crate::coordination::retained_owner_wait;
use eliot_core::{ErrorCode, api::*};
impl Store {
    pub fn runtime_journal_unused(&self, scope: &core::ExecutionScope) -> Result<bool> {
        match scope {
            core::ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } => self.runtime_generation_unused(agent_id, *generation),
            core::ExecutionScope::TaskAttempt { attempt_id, .. } => {
                self.task_runtime_unused(attempt_id)
            }
        }
    }

    fn task_runtime_unused(&self, id: &str) -> Result<bool> {
        let settled: bool = db!(self.connection.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM task_attempts WHERE attempt_id=?1
                AND status NOT IN ('stopped','parked'))",
            [id],
            |row| row.get(0)
        ));
        Ok(settled && self.task_writer_stopped(id)?)
    }

    pub fn runtime_generation_unused(&self, id: &str, generation: i64) -> Result<bool> {
        let num = parse_agent_id(id)?;
        let finished: bool = db!(self.connection.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM agents a
             LEFT JOIN task_attempts t ON t.attempt_id=a.attempt_id
             WHERE a.id=?1 AND (a.generation<?2 OR a.capacity_generation=?2
                OR (a.generation=?2 AND a.state NOT IN ('stopped','failed'))
                OR t.status NOT IN ('stopped','parked')))",
            params![num, generation],
            |row| row.get(0)
        ));
        Ok(finished
            && crate::agent_custody::custody_blocker_tx(&self.connection, num, false, None)?
                .is_none())
    }

    pub fn runtime_session_unused(
        &self,
        owner: &str,
        generation: i64,
        expired: bool,
    ) -> Result<bool> {
        // Older Task runtimes named the session directory after the Attempt.
        let attempt = if core::parse_mutation_id(owner).is_ok() {
            if !expired {
                return Ok(false);
            }
            owner.to_owned()
        } else if let Some(scope) = self.agent_task_scope(parse_agent_id(owner)?)? {
            scope.attempt_id
        } else {
            // Continue can use the original directory across several generations.
            return Ok(expired
                && self.runtime_generation_unused(owner, generation)?
                && self
                    .get_agent(owner)?
                    .is_none_or(|a| a.native_scope.is_none()));
        };
        let finished: bool = db!(self.connection.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM task_attempts a JOIN tasks t ON t.id=a.task_id
             WHERE a.attempt_id=?1 AND t.status NOT IN ('done','cancelled'))",
            [&attempt],
            |row| row.get(0)
        ));
        Ok(finished && self.task_runtime_unused(&attempt)?)
    }

    pub fn runtime_temp_unused(&self, owner: &str) -> Result<bool> {
        if let Some(id) = owner.strip_prefix("task-") {
            return self.task_runtime_unused(id);
        }
        if let Some((id, generation)) = owner.split_once('-')
            && let Ok(generation) = generation.parse::<i64>()
        {
            return self.runtime_generation_unused(id, generation);
        }
        // Legacy names do not identify their writer. Wait until all runtimes are idle.
        Ok(owner.parse::<Ulid>().is_ok() && db!(self.connection.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM processes WHERE state!='exited') AND NOT EXISTS(SELECT 1 FROM task_attempts WHERE status IN ('starting','running','stopping'))",[],|row|row.get(0))))
    }

    pub fn generation_has_open_stop(&self, agent: &str, generation: i64) -> Result<bool> {
        self.ensure_committed_reads()?;
        let agent_num = parse_agent_id(agent)?;
        crate::has_in_flight_stop_tx(&self.connection, agent_num, generation)
    }

    /// Watch through Removing so a refused removal restoring Ready does not
    /// look like a newly registered checkout.
    pub fn worktree_controller_keys(&self) -> Result<Vec<(String, String)>> {
        self.ensure_committed_reads()?;
        let mut stmt = db!(self.connection.prepare_cached(
            "SELECT 'a'||agent, worktree_path FROM workspaces
             WHERE agent IS NOT NULL AND phase IN ('ready','unknown','removing')"
        ));
        let keys = db!(stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?))));
        Ok(db!(keys.collect::<rusqlite::Result<_>>()))
    }

    pub fn project_in_use(&self, id: &str, path: &str) -> Result<bool> {
        let pending = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM commands WHERE principal=?1
             AND state IN ('accepted','queued','dispatched'))",
                [format!("project:{id}")],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?;
        if pending {
            return Ok(true);
        }
        let checkout = cleanup_path(path);
        let mut query = self
            .connection
            .prepare(
                "SELECT a.project FROM agents a
              WHERE a.state NOT IN ('stopped','failed')
                 OR EXISTS(SELECT 1 FROM source_state s WHERE s.agent=a.id
                            AND s.state='open' AND s.source NOT IN ('daemon','os','git','workspace_process'))
                 OR EXISTS(SELECT 1 FROM commands c WHERE c.target=a.id
                            AND c.state IN ('accepted','queued','dispatched'))
                 OR EXISTS(SELECT 1 FROM processes p WHERE p.state!='exited'
                            AND p.owner IN ('agent:a'||a.id||'#'||a.generation,
                                            'workspace:a'||a.id||'#'||a.generation))",
            )
            .map_err(sql_error!())?;
        let mut registered = self
            .connection
            .prepare("SELECT EXISTS(SELECT 1 FROM project_registrations WHERE id=?1)")
            .map_err(sql_error!())?;
        let mut rows = query.query([]).map_err(sql_error!())?;
        while let Some(row) = rows.next().map_err(sql_error!())? {
            let project: String = row.get(0).map_err(sql_error!())?;
            if project == id {
                return Ok(true);
            }
            if cleanup_path(&project) != checkout {
                continue;
            }
            let names_registration: bool = registered
                .query_row([&project], |row| row.get(0))
                .map_err(sql_error!())?;
            if !names_registration {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
pub(super) fn cleanup_path(path: &str) -> std::path::PathBuf {
    #[cfg(windows)]
    {
        let path = path.replace('\\', "/");
        let path = path.strip_prefix("//?/").unwrap_or(&path);
        std::path::PathBuf::from(path.to_ascii_lowercase())
    }
    #[cfg(not(windows))]
    std::path::PathBuf::from(path)
}
// The creating operation owns the row, even when a later publication reuses
// the same ref name. Only the original operation can bind its readback.
pub(crate) fn record_git_tx(tx: &Connection, id: &str, path: &str, body: Value) -> Result<()> {
    let raw = encode_json(&body)?;
    if body["state"] == "live" {
        // Only the latest publication owns this head or native PR. Do not
        // retire an unresolved sender or a receipt for another endpoint.
        db!(tx.execute(
            "UPDATE git_resources AS a SET body=json_set(a.body,'$.state','superseded')
             WHERE json_valid(a.body) AND a.cleanup_state='live' AND a.id<>?1
               AND a.generation=json_extract(?2,'$.gen')
               AND json_extract(a.body,'$.task')=json_extract(?2,'$.task')
               AND json_extract(a.body,'$.kind')=json_extract(?2,'$.kind')
               AND json_extract(a.body,'$.reference')=json_extract(?2,'$.reference')
               AND json_extract(a.body,'$.pr') IS json_extract(?2,'$.pr')
               AND EXISTS (SELECT 1 FROM integration_steps old JOIN integration_steps new
                 ON new.common_dir=old.common_dir AND json_extract(new.transport,'$.endpoint')=json_extract(old.transport,'$.endpoint')
                 WHERE old.id=json_extract(a.body,'$.op_id') AND new.id=json_extract(?2,'$.op_id'))",
            params![id,raw]));
    }
    let changed = db!(tx.execute(
        "INSERT INTO git_resources(id,generation,path,body,seq)
         SELECT ?1,COALESCE(json_extract(?3,'$.gen'),0),?2,?3,COALESCE(MAX(seq),0)+1 FROM git_resources WHERE true
         ON CONFLICT(id) DO UPDATE SET body=excluded.body
         WHERE git_resources.path=excluded.path
           AND json_extract(git_resources.body,'$.op_id')=json_extract(excluded.body,'$.op_id')
           AND json_extract(git_resources.body,'$.kind')=json_extract(excluded.body,'$.kind')
           AND json_extract(git_resources.body,'$.oid')=json_extract(excluded.body,'$.oid')",
        params![id,path,raw]));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Git resource binding changed",
        ));
    }
    Ok(())
}

/// Scalar head of one due ledger row. Discovery never decodes the body.
pub struct DueGitResourceHead {
    pub id: String,
    pub common: String,
    pub due_at: i64,
}

/// How one Git removal attempt settled. Final facts leave the ledger;
/// conditional facts park without a clock until their deciding input
/// re-arms them; only genuinely transient failures keep a recheck delay.
pub enum GitRemovalOutcome {
    Removed,
    /// The pin vanished before any removal was recorded. No longer owned.
    Lost,
    /// The published head (or local pin) belongs to someone else now.
    /// Preserved and no longer owned.
    Foreign,
    Retained {
        wait: OwnerWait,
        parked: Option<GitParkReason>,
    },
    RegistrationMissing {
        project: String,
        wait: OwnerWait,
    },
}

/// The deciding input a parked row waits for. Parked rows carry no due
/// instant; the matching input re-arms them instead of a fixed clock.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GitParkReason {
    MergeProof,
    NotAllowed,
    OriginSweep,
}

impl GitParkReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MergeProof => "merge_proof",
            Self::NotAllowed => "not_allowed",
            Self::OriginSweep => "origin_sweep",
        }
    }
}

/// First live wait of one creating operation, if any. Every retained sync
/// for the operation keys off this single read.
fn retained_pending_tx(tx: &Transaction<'_>, op: &str) -> Result<Option<OwnerWait>> {
    let pending: Option<String> = db!(tx
        .query_row(
            "SELECT json_extract(body,'$.wait') FROM git_resources
             WHERE json_valid(body) AND json_extract(body,'$.op_id')=?1
               AND json_type(body,'$.wait')='object'
               AND cleanup_state<>'removed' ORDER BY seq LIMIT 1",
            [op],
            |r| r.get(0)
        )
        .optional());
    pending.as_deref().map(decode_typed_json).transpose()
}

#[derive(serde::Deserialize)]
pub struct GitResource {
    pub kind: String,
    pub task: Option<String>,
    pub pr: Option<u64>,
    pub repository_id: Option<u64>,
    pub id: String,
    pub op_id: String,
    pub removal: Option<String>,
    pub boot: Option<String>,
    #[serde(default)]
    pub armed: bool,
    pub process: Option<core::ProcessIdentity>,
    pub state: String,
    pub repo: String,
    pub common: String,
    pub reference: String,
    pub oid: String,
    pub remote: Option<String>,
    pub endpoint_digest: Option<String>,
    pub branch: Option<ArtifactView>,
}

fn ref_id(op: &str, reference: &str) -> String {
    format!(
        "git:{op}:{}",
        core::task_revision_digest(reference.as_bytes())
    )
}

pub(crate) fn reserve_task_ref_tx(
    tx: &Connection,
    op: &str,
    scope: &core::CommandScope,
    input: &core::WorkspacePreparationInput,
    reference: &str,
    oid: &str,
) -> Result<()> {
    let id = ref_id(op, reference);
    record_git_tx(
        tx,
        &id,
        &id,
        json!({"kind":"archive_ref","state":"planned","op_id":op,
        "task":scope.task,"gen":scope.r#gen,"attempt":scope.attempt_id,
        "repo":input.repo_path,"common":input.repo_common_dir,"reference":reference,"oid":oid}),
    )
}

impl Store {
    /// Reserve the archive ref for a Task branch tip the remover is about
    /// to delete. Same body shape as a Task cleanup archive; the row only
    /// becomes due after the tip's remote row leaves the released set.
    pub fn record_task_tip_archive(&mut self, row: &GitResource, _now: i64) -> Result<()> {
        let task = row.task.as_deref().ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "Task branch row names no Task")
        })?;
        let leaf = row
            .reference
            .strip_prefix("refs/heads/swarm/")
            .ok_or_else(|| Error::new(ErrorCode::InvalidBranch, "Not a Task branch ref"))?;
        let reference = format!("refs/swarm/archive/{leaf}-{}", row.op_id);
        let id = ref_id(&row.op_id, &reference);
        self.task_write(|tx| {
            let step: Option<(Option<String>, Option<i64>)> = db!(tx
                .query_row(
                    "SELECT COALESCE(json_extract(input,'$.author.attempt_id'),json_extract(input,'$.scope.attempt_id')),gen
                     FROM integration_steps WHERE id=?1",
                    [&row.op_id],
                    |r| Ok((r.get(0)?, r.get(1)?))
                )
                .optional());
            let (attempt, generation) = step
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task receipt step is gone"))?;
            record_git_tx(
                tx,
                &id,
                &id,
                json!({"kind":"archive_ref","state":"planned","op_id":row.op_id,
                "task":task,"gen":generation,"attempt":attempt,
                "repo":row.repo,"common":row.common,"reference":reference,"oid":row.oid}),
            )?;
            Ok(())
        })
    }
}

// One worker slot per repository common directory. Rows without a recorded
// common share the empty slot instead of blocking every repository.
const GIT_COMMON_SQL: &str = "COALESCE(json_extract(a.body,'$.common'),'')";

// Workspace deletion and publication are separate authorities. A generation
// alone never proves that its writer or handoff has finished.
const RELEASED_GIT: &str = "FROM git_resources a WHERE json_valid(a.body)
    AND a.cleanup_state IN ('planned','live','removing','retained')
    AND json_extract(a.body,'$.reference') IS NOT NULL
    AND CASE
      WHEN json_type(a.body,'$.branch')='object' THEN
        a.cleanup_state<>'planned' OR json_extract(a.body,'$.kind')='archive_ref'
      WHEN json_extract(a.body,'$.kind') IN ('remote_branch','pull_request') THEN
        a.cleanup_state<>'planned' AND EXISTS (
          SELECT 1 FROM tasks t WHERE t.id=json_extract(a.body,'$.task')
            AND (a.generation<t.gen OR t.status IN ('done','cancelled'))
            AND (a.cleanup_state='removing' OR t.held_reason IS NOT 'blocked:owner_stop'))
        AND NOT EXISTS (
          SELECT 1 FROM task_attempts x WHERE x.task_id=json_extract(a.body,'$.task')
            AND x.gen=a.generation AND x.role='executor'
            AND NOT (x.status IN ('stopped','parked','lost')
              AND (x.status<>'lost' OR x.native_work='confirmed_absent')
              ))
        AND (json_extract(a.body,'$.kind')='pull_request' OR NOT EXISTS (
          SELECT 1 FROM git_resources p WHERE json_valid(p.body) AND p.generation=a.generation
            AND p.cleanup_state IN ('planned','live','removing','retained')
            AND json_extract(p.body,'$.task')=json_extract(a.body,'$.task')
            AND json_extract(p.body,'$.reference')=json_extract(a.body,'$.reference')
            AND json_extract(p.body,'$.kind')='pull_request'))
      WHEN json_extract(a.body,'$.workspace') IS NOT NULL THEN NOT EXISTS (
        SELECT 1 FROM workspaces w WHERE w.worktree_path=json_extract(a.body,'$.workspace') AND w.phase<>'removed')
      WHEN json_extract(a.body,'$.kind')='archive_ref' THEN (EXISTS (
        SELECT 1 FROM integration_steps s WHERE s.id=json_extract(a.body,'$.op_id') AND s.kind='cleanup'
          AND s.state='done' AND s.outcome='ok')
        OR EXISTS (
          SELECT 1 FROM git_resources r WHERE r.id='git:remote_branch:'||json_extract(a.body,'$.op_id')
            AND r.cleanup_state IN ('removed','foreign')))
      WHEN json_extract(a.body,'$.kind')='cloud_ref' THEN EXISTS (
        SELECT 1 FROM tasks t WHERE t.id=json_extract(a.body,'$.task') AND t.status IN ('done','cancelled')
          AND NOT EXISTS (SELECT 1 FROM integration_steps s WHERE s.task_id=t.id AND s.state IN ('planned','sending','unknown')))
      ELSE 0 END";

fn git_resource_wakes_on(
    connection: &Connection,
    now: i64,
    exclude: &str,
    limit: i64,
) -> Result<(Vec<DueGitResourceHead>, Option<i64>)> {
    const DUE: &str = "COALESCE(json_extract(a.body,'$.due_at'),0)";
    let mut deadline = db!(connection.prepare_cached(&format!(
        "SELECT MIN({DUE}) {RELEASED_GIT}
           AND json_extract(a.body,'$.parked') IS NULL
           AND {GIT_COMMON_SQL} NOT IN (SELECT value FROM json_each(?1))"
    )));
    let next: Option<i64> = db!(deadline.query_row([exclude], |row| row.get(0)));
    // A future deadline has no head to dispatch. Do not sort or spool
    // the future inventory into a window just to find that deadline.
    if limit <= 0 || next.is_none_or(|at| at > now) {
        return Ok((Vec::new(), next));
    }
    let mut stmt = db!(connection.prepare_cached(&format!(
        "SELECT a.id,{GIT_COMMON_SQL},{DUE} {RELEASED_GIT}
           AND {DUE}<=?1 AND json_extract(a.body,'$.parked') IS NULL
           AND {GIT_COMMON_SQL} NOT IN (SELECT value FROM json_each(?2))
         ORDER BY json_extract(a.body,'$.due_at'),a.seq LIMIT ?3"
    )));
    let mut rows = db!(stmt.query(params![now, exclude, limit]));
    let mut heads = Vec::new();
    while let Some(row) = db!(rows.next()) {
        heads.push(DueGitResourceHead {
            id: db!(row.get(0)),
            common: db!(row.get(1)),
            due_at: db!(row.get(2)),
        });
    }
    Ok((heads, next))
}

#[cfg(test)]
#[test]
fn git_cleanup_registration_rearms_exact_project_without_timer() {
    crate::store_regression_tests::register_test_harness_metadata();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("eliot.db");
    let mut writer = Store::open(&path).unwrap();
    let project = |id: &str| crate::ProjectRegistrationInput {
        id: id.into(),
        name: None,
        shared_workspace: false,
        command_guards: serde_json::Value::Null,
        policy: None,
        checkout: root.to_string_lossy().into_owned(),
        repo_common_dir: root.to_string_lossy().into_owned(),
        git: None,
        profiles: vec![],
        actions: vec![],
    };
    for (id, park) in [("affected", "project-a"), ("retained", "project-b")] {
        let task = ulid::Ulid::generate().to_string();
        let attempt = ulid::Ulid::generate().to_string();
        writer
            .connection
            .execute(
                "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
               project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
               counters,created_at,updated_at,current_attempt_id)
             VALUES (?1,2,1,'done','fixture','[]','change','direct',0,'[]',
               ?2,?1,1,0,0,'{}',10,10,?3)",
                params![task, park, attempt],
            )
            .unwrap();
        record_git_tx(
            &writer.connection,
            id,
            id,
            json!({
                "kind": "remote_branch", "state": "retained", "gen": 1,
                "task": task, "reference": id, "common": id,
                "parked": "publication_registration", "parked_project": park,
            }),
        )
        .unwrap();
    }
    let reader = Store::open_read_only(&path).unwrap();
    let wakes = |now| reader.git_resource_wakes(now, "[]", 8).unwrap();
    assert!(wakes(100_000).1.is_none());
    assert!(
        !writer
            .upsert_project_registration("owner", &project("project-c"), 10)
            .unwrap()
            .value
            .1
    );
    assert!(wakes(100_000).1.is_none());
    assert!(
        writer
            .upsert_project_registration("owner", &project("project-a"), 11)
            .unwrap()
            .value
            .1
    );
    let (heads, next) = wakes(100_000);
    assert_eq!(next, Some(11));
    assert_eq!(
        heads
            .iter()
            .map(|head| head.id.as_str())
            .collect::<Vec<_>>(),
        ["affected"]
    );
    assert!(
        !writer
            .upsert_project_registration("owner", &project("project-a"), 12)
            .unwrap()
            .value
            .1
    );
    assert_eq!(wakes(100_000).1, Some(11));
    drop(reader);
    drop(writer);
    temp.close().unwrap();
}

#[cfg(test)]
#[test]
fn git_cleanup_registration_writer_rechecks_late_matching_commit() {
    crate::store_regression_tests::register_test_harness_metadata();
    let id = || ulid::Ulid::generate().to_string();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut store = Store::open(&root.join("eliot.db")).unwrap();
    let mut workflow = core::api::WorkflowDefinition::default();
    workflow.gate.claim = "owner".into();
    workflow.gate.cleanup = "auto".into();
    store
        .bootstrap_definitions(Some(&workflow), None, false, None)
        .unwrap();
    let (task, attempt) = (id(), id());
    let workspace = format!("task:{attempt}");
    let scope = core::CommandScope {
        task: task.clone(),
        rev: 1,
        r#gen: 1,
        attempt_id: attempt.clone(),
        op_id: id(),
    };
    let head = format!(
        "refs/heads/{}",
        scope.workspace_branch(core::AttemptRole::Executor)
    );
    let oid = "a".repeat(40);
    let checkout = root.to_string_lossy().into_owned();
    let transport = core::api::PublicationTarget {
        repository: "missing".into(),
        registration_revision: 1,
        canonical_checkout: checkout.clone(),
        common_dir: checkout.clone(),
        endpoint: "unused".into(),
    };
    store.connection.execute(
        "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,project_id,
           budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,counters,created_at,
           updated_at,current_attempt_id)
         VALUES (?1,1,1,'done','fixture','[]','change','direct',0,'[]','missing',?1,1,0,0,'{}',1,1,?2)",
        params![task, attempt],
    ).unwrap();
    store
        .connection
        .execute(
            "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
           budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
         VALUES (?1,1,?2,1,'executor',1,'stopped','spent','observed',1,'{}',1,1)",
            params![task, attempt],
        )
        .unwrap();
    store
        .connection
        .execute(
            "INSERT INTO workspaces(id,target_generation,project,repo_path,repo_common_dir,
           requested_branch,base_oid,worktree_path,frozen_setup,phase,updated_at)
         VALUES (?1,1,'missing',?2,?2,?3,?4,?2,'{}','removed',1)",
            params![workspace, checkout, head, oid],
        )
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE task_attempts SET workspace_id=?2 WHERE task_id=?1 AND attempt_id=?3",
            params![task, workspace, attempt],
        )
        .unwrap();
    // A terminal Task may still carry the owner pause in its durable receipt.
    // Exercise the actual admission fence without issuing a Git command.
    for case in [
        "cancelled",
        "paused",
        "unsettled",
        "wrong_attempt",
        "incomplete",
        "sender",
        "stale_sender",
        "old_oid",
        "foreign_ref",
        "cloud_ref",
        "remote_branch",
        "pull_request",
    ] {
        let tx = store.connection.transaction().unwrap();
        let op = id();
        let status = if case == "paused" {
            "held"
        } else {
            "cancelled"
        };
        tx.execute(
            "UPDATE tasks SET status=?2,held_reason='blocked:owner_stop' WHERE id=?1",
            params![task, status],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,
                transport,admissions,new_oid,updated_at,outcome)
             VALUES (?1,?2,1,1,?3,'cleanup',?4,?5,'{}','{}',?6,1,'ok')",
            params![
                op,
                task,
                checkout,
                if case == "unsettled" {
                    "unknown"
                } else {
                    "done"
                },
                json!({"scope":scope}).to_string(),
                oid
            ],
        )
        .unwrap();
        let mut body = json!({
            "id":"archive", "kind":"archive_ref", "state":"retained", "task":task, "gen":1,
            "attempt":attempt, "op_id":op, "repo":checkout, "common":checkout,
            "reference":format!("refs/swarm/archive/{task}-g1"), "oid":oid
        });
        match case {
            "incomplete" => body["removal"] = json!("prior"),
            "sender" | "stale_sender" => {
                body["removal"] = json!("prior");
                body["boot"] = json!("boot");
                body["armed"] = json!(true);
            }
            "wrong_attempt" => body["attempt"] = json!(id()),
            "foreign_ref" => body["reference"] = json!("refs/eliot/archive/other"),
            "cloud_ref" | "remote_branch" | "pull_request" => body["kind"] = json!(case),
            _ => {}
        }
        record_git_tx(&tx, "archive", "archive", body.clone()).unwrap();
        let mut row = serde_json::from_value::<GitResource>(body).unwrap();
        if case == "old_oid" {
            row.oid = "b".repeat(40);
        }
        if case == "stale_sender" {
            row.armed = false;
        }
        let result = Store::begin_git_removal_tx(&tx, &row, "remove", "boot");
        if case == "cancelled" {
            result.unwrap();
        } else {
            assert_eq!(
                result.unwrap_err().code,
                ErrorCode::IdentityChanged,
                "{case}"
            );
        }
        let raw: String = tx
            .query_row(
                "SELECT body FROM git_resources WHERE id='archive'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let mut current: GitResource = serde_json::from_str(&raw).unwrap();
        if case != "cancelled" {
            assert_eq!(current.state, "retained", "{case}");
            continue;
        }
        // Restart before the local CAS, then a failed CAS retained for readback.
        assert_eq!(current.state, "removing");
        assert_eq!(current.removal.as_deref(), Some("remove"));
        Store::begin_git_removal_tx(&tx, &current, "next", "second").unwrap();
        tx.execute(
            "UPDATE git_resources SET body=json_set(body,'$.state','retained') WHERE id='archive'",
            [],
        )
        .unwrap();
        current.state = "retained".into();
        assert!(Store::begin_git_removal_tx(&tx, &current, "stale", "boot").is_err());
        current.removal = Some("next".into());
        current.boot = Some("second".into());
        Store::begin_git_removal_tx(&tx, &current, "retry", "third").unwrap();
    }
    let mut rows = Vec::new();
    for path in ["park-first", "commit-first", "sender-first"] {
        let op = id();
        store
            .connection
            .execute(
                "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,
               transport,admissions,new_oid,observed_oid,updated_at,outcome,sender_started)
             VALUES (?1,?2,1,1,?3,'push_branch','done',?4,?5,?6,?7,?7,1,'published',1)",
                params![
                    op,
                    task,
                    checkout,
                    json!({"author":scope}).to_string(),
                    serde_json::to_string(&transport).unwrap(),
                    json!({"forge":{"head_ref":head}}).to_string(),
                    oid
                ],
            )
            .unwrap();
        let body = json!({
            "id": path, "kind": "remote_branch", "state": "retained", "gen": 1, "task": task,
            "reference": head, "repo": checkout, "common": checkout, "op_id": op, "oid": oid, "due_at": 5,
        });
        record_git_tx(&store.connection, path, path, body.clone()).unwrap();
        let row = serde_json::from_value::<GitResource>(body).unwrap();
        assert!(matches!(
            store.publication_removal_read(&row).unwrap(),
            crate::PublicationRemovalRead::RegistrationMissing { project } if project == "missing"
        ));
        rows.push(row);
    }
    let outcome = GitRemovalOutcome::RegistrationMissing {
        project: "missing".into(),
        wait: OwnerWait {
            reason: "registration absent".into(),
            next_step: "wait for registration".into(),
            next_at_ms: None,
            owner_action: None,
        },
    };
    let due = |store: &Store, id: &str| -> Option<i64> {
        store
            .connection
            .query_row(
                "SELECT json_extract(body,'$.due_at') FROM git_resources WHERE id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
    };
    store.settle_git_removal(&rows[0], &outcome, 6).unwrap();
    assert_eq!(due(&store, "park-first"), None);
    store.connection.execute(
        "UPDATE git_resources SET body=json_set(body,'$.state','removing','$.removal','other-sender',
            '$.armed',json('true')) WHERE id='sender-first'", [],
    ).unwrap();
    store.settle_git_removal(&rows[2], &outcome, 6).unwrap();
    assert_eq!(due(&store, "sender-first"), Some(5));
    assert!(
        store
            .upsert_project_registration(
                "owner",
                &crate::ProjectRegistrationInput {
                    id: "missing".into(),
                    name: None,
                    shared_workspace: false,
                    command_guards: serde_json::Value::Null,
                    policy: None,
                    checkout: checkout.clone(),
                    repo_common_dir: checkout,
                    git: None,
                    profiles: vec![],
                    actions: vec![],
                },
                7
            )
            .unwrap()
            .value
            .1
    );
    store.settle_git_removal(&rows[1], &outcome, 8).unwrap();
    assert_eq!(due(&store, "park-first"), Some(7));
    assert_eq!(due(&store, "commit-first"), Some(5));

    // Restoring publication opens a new interval, not a deletion lease.
    let row = &rows[0];
    let git = serde_json::from_value(json!({"publication":{
        "remotes":{"origin":transport.endpoint}, "task_publication":"pull_request",
        "github_cli":{"program":root.join("gh"),"config_dir":root,"host":"github.com",
            "repository":"owner/name","base_ref":"main"}
    }}))
    .unwrap();
    store
        .upsert_project_registration(
            "owner",
            &crate::ProjectRegistrationInput {
                id: transport.repository.clone(),
                name: None,
                shared_workspace: false,
                command_guards: serde_json::Value::Null,
                policy: None,
                checkout: row.repo.clone(),
                repo_common_dir: row.common.clone(),
                git: Some(git),
                profiles: vec![],
                actions: vec![],
            },
            9,
        )
        .unwrap();
    assert!(store.publication_removal_read(row).is_err_and(
        |err| err.failure_where.as_deref() == Some("publication.admission.registration")
    ));
    // One origin read answers every retained ref of the project, whatever
    // folder each was recorded with. The active sender row stays out.
    let input = store.origin_sweep_input_for_row(row).unwrap().unwrap();
    assert_eq!(input.project, "missing");
    assert_eq!(input.endpoint, transport.endpoint);
    assert_eq!(input.rows.len(), 2);
    // A transient failure on a finished Task's still-present ref keeps its
    // bounded retry so the delete runs again through the ordinary due path.
    let stale = GitRemovalOutcome::Retained {
        wait: OwnerWait {
            reason: "stale".into(),
            next_step: "wait".into(),
            next_at_ms: Some(60_000),
            owner_action: None,
        },
        parked: None,
    };
    store.settle_git_removal(&rows[1], &stale, 10).unwrap();
    assert_eq!(due(&store, "commit-first"), Some(60_000));
    let parked: Option<String> = store
        .connection
        .query_row(
            "SELECT json_extract(body,'$.parked') FROM git_resources WHERE id='commit-first'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(parked, None);
    // An absent origin ref closes the local record.
    store
        .settle_git_removal(&rows[1], &GitRemovalOutcome::Removed, 11)
        .unwrap();
    let state: String = store
        .connection
        .query_row(
            "SELECT json_extract(body,'$.state') FROM git_resources WHERE id='commit-first'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "removed");
    // A present or unreachable examined ref parks without a timer; rows the
    // sweep did not examine and the armed sender row are untouched.
    store
        .park_origin_sweep_project("missing", &["park-first".to_owned()], 11)
        .unwrap();
    let (due_at, parked): (Option<i64>, Option<String>) = store
        .connection
        .query_row(
            "SELECT json_extract(body,'$.due_at'),json_extract(body,'$.parked')
         FROM git_resources WHERE id='park-first'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(due_at, None);
    assert_eq!(parked.as_deref(), Some("origin_sweep"));
    assert_eq!(due(&store, "sender-first"), Some(5));
    drop(store);
    temp.close().unwrap();
}

#[cfg(test)]
#[test]
fn git_resource_wakes_preserves_deadline_and_page_order() {
    crate::store_regression_tests::register_test_harness_metadata();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("eliot.db");
    let writer = Store::open(&path).unwrap();
    for (id, common, due, parked) in [
        ("null", json!("site"), None, None),
        ("negative", json!("site"), Some(-7), None),
        ("parked", json!("site"), Some(-99), Some("waiting")),
        ("busy", json!("busy"), Some(-100), None),
        ("future", json!("future-repo"), Some(10), None),
        ("same-due", json!("site"), Some(-7), None),
    ] {
        let mut body = json!({
            "kind": "archive_ref", "state": "live", "gen": 1,
            "branch": {}, "reference": id, "common": common,
        });
        if let Some(due) = due {
            body["due_at"] = json!(due);
        }
        if let Some(parked) = parked {
            body["parked"] = json!(parked);
        }
        record_git_tx(&writer.connection, id, id, body).unwrap();
    }
    let readers = crate::ProjectionReaders::new(path.clone());
    let wakes = |now, exclude, limit| {
        readers
            .read(|store| store.git_resource_wakes(now, exclude, limit))
            .unwrap()
    };
    let (heads, next) = wakes(0, r#"["busy"]"#, 1);
    assert_eq!(
        heads.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        ["null"]
    );
    assert_eq!(next, Some(-7));
    let (heads, next) = wakes(0, r#"["busy"]"#, 8);
    assert_eq!(
        heads.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        ["null", "negative", "same-due"]
    );
    assert_eq!(next, Some(-7));
    let (heads, next) = wakes(0, r#"["busy","site"]"#, 8);
    assert!(heads.is_empty());
    assert_eq!(next, Some(10));
    let (heads, next) = wakes(10, r#"["busy","site"]"#, 8);
    assert_eq!(heads[0].id, "future");
    assert_eq!(next, Some(10));
    let (heads, next) = wakes(0, r#"["busy"]"#, 0);
    assert!(heads.is_empty());
    assert_eq!(next, Some(-7));
    // The same public entry also pins a standalone read when not called
    // from an existing ProjectionReaders transaction.
    let standalone = Store::open_read_only(&path).unwrap();
    let (heads, next) = standalone.git_resource_wakes(0, r#"["busy"]"#, 1).unwrap();
    assert_eq!(heads[0].id, "null");
    assert_eq!(next, Some(-7));
    drop(standalone);
    drop(readers);
    drop(writer);
    temp.close().unwrap();
}

impl Store {
    /// Read the deadline and due heads from one committed snapshot.
    /// A due head identifies work; it does not authorize a filesystem effect.
    pub fn git_resource_wakes(
        &self,
        now: i64,
        exclude: &str,
        limit: i64,
    ) -> Result<(Vec<DueGitResourceHead>, Option<i64>)> {
        let _snapshot = self.begin_projection()?;
        git_resource_wakes_on(&self.connection, now, exclude, limit)
    }

    /// Oldest due row in one repository, undecided until the worker decodes
    /// it. The worker re-selects at dispatch so a stale head never acts.
    pub fn due_git_resource_raw_in(
        &self,
        now: i64,
        common: &str,
    ) -> Result<Option<(String, String)>> {
        let mut stmt = db!(self.connection.prepare_cached(&format!(
            "SELECT a.id,json_set(a.body,'$.id',a.id) {RELEASED_GIT}
               AND COALESCE(json_extract(a.body,'$.due_at'),0)<=?1
               AND json_extract(a.body,'$.parked') IS NULL
               AND {GIT_COMMON_SQL}=?2
             ORDER BY json_extract(a.body,'$.due_at'),a.seq LIMIT 1"
        )));
        Ok(db!(stmt
            .query_row(params![now, common], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .optional()))
    }

    /// Fence one row the worker could not decode. The row keeps its state;
    /// only its due instant and wait move, and the creating operation's
    /// Owner wait stays in sync exactly like a settled retention.
    pub fn defer_git_resource(&mut self, id: &str, wait: &OwnerWait, now: i64) -> Result<()> {
        self.task_write(|tx| {
            let changed = db!(tx.execute(
                "UPDATE git_resources SET body=json_set(body,'$.due_at',?2,'$.wait',json(?3))
                 WHERE json_valid(body) AND id=?1
                   AND cleanup_state IN ('planned','live','removing','retained')",
                params![id, wait.next_at_ms, encode_json(wait)?]
            ));
            if changed == 0 {
                return Ok(());
            }
            let op: Option<String> = db!(tx
                .query_row(
                    "SELECT json_extract(body,'$.op_id') FROM git_resources WHERE id=?1",
                    [id],
                    |r| r.get(0)
                )
                .optional());
            let Some(op) = op else { return Ok(()) };
            let pending = retained_pending_tx(tx, &op)?;
            crate::coordination::sync_owner_wait_tx(
                tx,
                &format!(
                    "git:retention:{}",
                    core::task_revision_digest(op.as_bytes())
                ),
                retained_owner_wait(pending).as_ref(),
                now,
            )?;
            Ok(())
        })
    }
}

/// One finished Task's retained refs with the live origin that answers
/// them all. The recorded folder never matters, only the registered
/// origin and the exact ref.
pub struct OriginSweepInput {
    pub project: String,
    pub checkout: String,
    pub endpoint: String,
    pub rows: Vec<GitResource>,
}

/// A row the remover can delete right now never belongs to the read-only
/// sweep, even when retained. The sweep owns only rows without delete
/// authority (moved checkout, changed registration).
fn sweep_owns_git_row(store: &Store, row: &GitResource) -> bool {
    !matches!(
        store.publication_removal_read(row),
        Ok(crate::PublicationRemovalRead::Ready(..))
    )
}

impl Store {
    /// Every retained branch or PR ref without delete authority in the row's
    /// project, with the project's currently registered origin. None when
    /// this row is Ready, is not a finished Task's retained ref, or the
    /// project has no registered origin to read.
    pub fn origin_sweep_input_for_row(
        &self,
        row: &GitResource,
    ) -> Result<Option<OriginSweepInput>> {
        if row.state != "retained" || !matches!(row.kind.as_str(), "remote_branch" | "pull_request")
        {
            return Ok(None);
        }
        let Some(task) = row.task.as_deref() else {
            return Ok(None);
        };
        self.ensure_committed_reads()?;
        if !sweep_owns_git_row(self, row) {
            return Ok(None);
        }
        let project: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT project_id FROM tasks WHERE id=?1 AND status IN ('done','cancelled')",
                [task],
                |row| row.get(0)
            )
            .optional());
        let Some(project) = project else {
            return Ok(None);
        };
        self.origin_sweep_input(&project)
    }

    fn origin_sweep_input(&self, project: &str) -> Result<Option<OriginSweepInput>> {
        let registration: Option<(String, Option<String>)> = db!(self
            .connection
            .query_row(
                "SELECT checkout,json_extract(git,'$.publication.remotes.origin')
                 FROM project_registrations WHERE id=?1",
                [project],
                |row| Ok((row.get(0)?, row.get(1)?))
            )
            .optional());
        let Some((checkout, Some(endpoint))) = registration else {
            return Ok(None);
        };
        let mut stmt = db!(self.connection.prepare(
            "SELECT a.id,json_set(a.body,'$.id',a.id) FROM git_resources a
             JOIN tasks t ON t.id=json_extract(a.body,'$.task')
             WHERE json_valid(a.body)
               AND json_extract(a.body,'$.kind') IN ('remote_branch','pull_request')
               AND json_extract(a.body,'$.state')='retained'
               AND t.project_id=?1 AND t.status IN ('done','cancelled')
             ORDER BY a.seq"
        ));
        let mut rows = db!(stmt.query([project]));
        let mut refs = Vec::new();
        while let Some(row) = db!(rows.next()) {
            let raw: String = db!(row.get(1));
            let decoded: GitResource = serde_json::from_str(&raw).map_err(|_| {
                Error::new(ErrorCode::SourceIntegrity, "Git resource row cannot decode")
            })?;
            if sweep_owns_git_row(self, &decoded) {
                refs.push(decoded);
            }
        }
        if refs.is_empty() {
            return Ok(None);
        }
        Ok(Some(OriginSweepInput {
            project: project.to_owned(),
            checkout,
            endpoint,
            rows: refs,
        }))
    }

    /// Park the examined refs an origin read left retained. No due instant:
    /// the next boot or registration change re-arms the sweep. Rows the
    /// sweep did not examine keep their own due instant and park marker.
    pub fn park_origin_sweep_project(
        &mut self,
        project: &str,
        ids: &[String],
        _now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE git_resources
                 SET body=json_remove(json_set(body,'$.due_at',NULL,'$.parked',?2),'$.wait.next_at_ms')
                 WHERE json_valid(body)
                   AND json_extract(body,'$.kind') IN ('remote_branch','pull_request')
                   AND json_extract(body,'$.state')='retained'
                   AND id IN (SELECT value FROM json_each(?3))
                   AND json_extract(body,'$.task') IN
                       (SELECT id FROM tasks WHERE project_id=?1 AND status IN ('done','cancelled'))",
                params![
                    project,
                    GitParkReason::OriginSweep.as_str(),
                    encode_json(&ids.to_vec())?
                ]
            ));
            Ok(())
        })
    }

    pub fn bind_git_sender(
        &mut self,
        op: &str,
        armed: bool,
        process: Option<&core::ProcessIdentity>,
    ) -> Result<()> {
        self.task_write(|tx|{
            let changed=db!(tx.execute(
                "UPDATE git_resources SET body=json_set(body,'$.armed',json(?2),'$.process',json(?3))
                 WHERE json_valid(body) AND cleanup_state='removing' AND json_extract(body,'$.removal')=?1
                   AND json_extract(body,'$.armed')=?4 AND (?3='null' OR json_extract(body,'$.process') IS NULL)",
                params![op,encode_json(&armed)?,encode_json(&process)?,!armed || process.is_some()]));
            if changed!=1 {return Err(Error::new(ErrorCode::IdentityChanged,"Git sender custody changed"));}
            Ok(())
        })
    }

    pub(crate) fn begin_git_removal_tx(
        tx: &Connection,
        row: &GitResource,
        op: &str,
        boot: &str,
    ) -> Result<()> {
        // Cancellation can retain the former pause reason. Only a completed
        // cleanup for this Task's local archive can disprove that pause here.
        let archive_task = row.task.as_deref().filter(|_| {
            row.kind == "archive_ref"
                && row.reference.starts_with("refs/swarm/archive/")
                && row.branch.is_none()
                && row.remote.is_none()
                // A failed local ref CAS keeps its operation identity for readback.
                && row.removal.is_some() == row.boot.is_some()
                && !row.armed
                && row.process.is_none()
        });
        let changed = db!(tx.execute(
            &format!(
                "UPDATE git_resources SET body=json_set(body,'$.state','removing','$.removal',?4,
                        '$.boot',?5,'$.armed',json('false'),'$.process',NULL)
                 WHERE id IN (SELECT a.id {RELEASED_GIT} AND a.id=?1 AND a.cleanup_state=?2
                  AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id=json_extract(a.body,'$.task')
                    AND t.held_reason='blocked:owner_stop'
                    AND NOT EXISTS (
                      SELECT 1 FROM integration_steps s
                      WHERE t.id=?6 AND t.status='cancelled' AND s.task_id=t.id
                        AND s.id=?9 AND s.id=json_extract(a.body,'$.op_id') AND s.gen=a.generation
                        AND s.kind='cleanup' AND s.state='done' AND s.outcome='ok'
                        AND s.sender_armed=0 AND s.sender_process IS NULL AND s.new_oid=?3
                        AND json_extract(s.input,'$.scope.attempt_id')=json_extract(a.body,'$.attempt')
                        AND json_extract(a.body,'$.kind')='archive_ref'
                        AND json_extract(a.body,'$.branch') IS NULL AND json_extract(a.body,'$.workspace') IS NULL
                        AND json_extract(a.body,'$.remote') IS NULL
                        AND json_extract(a.body,'$.reference')=?7 AND s.common_dir=?8
                        AND json_extract(a.body,'$.common')=s.common_dir
                        AND json_extract(a.body,'$.removal') IS ?10 AND json_extract(a.body,'$.boot') IS ?11
                        AND json_extract(a.body,'$.process') IS NULL
                        AND COALESCE(json_extract(a.body,'$.armed'),0)=0))
                  AND json_extract(a.body,'$.oid')=?3)"
            ),
            params![row.id, row.state, row.oid, op, boot, archive_task, row.reference, row.common,
                row.op_id, row.removal, row.boot]
        ));
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Git resource owner changed",
            ));
        }
        Ok(())
    }

    pub(crate) fn settle_git_removal_when(
        &mut self,
        row: &GitResource,
        outcome: &GitRemovalOutcome,
        now: i64,
        still_current: impl FnOnce(&Connection) -> Result<bool>,
    ) -> Result<Option<Event>> {
        self.task_write(|tx| {
            if !still_current(tx)? {
                return Ok(None);
            }
            // Terminal states leave the released set, which only admits
            // planned/live/removing/retained. A terminal row drops its due
            // instant, wait and park marker with the same write.
            let terminal = match outcome {
                GitRemovalOutcome::Removed => Some("removed"),
                GitRemovalOutcome::Lost => Some("lost"),
                GitRemovalOutcome::Foreign => Some("foreign"),
                GitRemovalOutcome::Retained { .. } | GitRemovalOutcome::RegistrationMissing { .. } => None,
            };
            let changed = if let Some(state) = terminal {
                db!(tx.execute(
                    "UPDATE git_resources SET body=json_set(json_remove(body,'$.due_at','$.wait','$.parked','$.parked_project'),'$.state',?2)
                     WHERE json_valid(body) AND id=?1 AND json_extract(body,'$.oid')=?3
                       AND (cleanup_state=?4 OR cleanup_state='removing')",
                    params![row.id, state, row.oid, row.state]
                ))
            } else {
                // A transient failure keeps its bounded retry so the delete
                // runs again through the ordinary due path. A conditional
                // park keeps its own mark, which boot, settings save and
                // mode restore already re-arm; records without delete
                // authority wait for the origin read instead of looping.
                let (wait, parked, project) = match outcome {
                    GitRemovalOutcome::Retained { wait, parked } => {
                        (wait, parked.map(GitParkReason::as_str), None)
                    }
                    GitRemovalOutcome::RegistrationMissing { project, wait } => {
                        (wait, Some("publication_registration"), Some(project.as_str()))
                    }
                    _ => unreachable!("terminal outcomes settle above"),
                };
                db!(tx.execute(
                    "UPDATE git_resources SET body=json_set(body,'$.state',CASE
                        WHEN json_extract(body,'$.armed') THEN 'removing'
                        WHEN cleanup_state='planned' AND json_type(body,'$.branch')='object' THEN 'planned'
                        ELSE 'retained' END,'$.due_at',?3,'$.wait',json(?2),'$.parked',?4,'$.parked_project',?7)
                    WHERE json_valid(body) AND id=?1 AND json_extract(body,'$.oid')=?5
                      AND (cleanup_state=?6 OR cleanup_state='removing')
                      AND (?7 IS NULL OR (
                        json_extract(body,'$.kind')='remote_branch' AND cleanup_state='retained'
                        AND json_extract(body,'$.remote') IS NULL
                        AND json_extract(body,'$.pr') IS NULL
                        AND json_extract(body,'$.removal') IS NULL
                        AND json_extract(body,'$.boot') IS NULL
                        AND COALESCE(json_extract(body,'$.armed'),0)=0
                        AND json_extract(body,'$.process') IS NULL
                        AND json_extract(body,'$.op_id')=?8
                        AND json_extract(body,'$.reference')=?9
                        AND json_extract(body,'$.task')=?10))",
                    params![row.id,encode_json(wait)?,wait.next_at_ms,parked,row.oid,row.state,project,row.op_id,row.reference,row.task]
                ))
            };
            if changed==0 {return Ok(None);}
            // One wait per creating operation, even for a whole reflog.
            let pending = retained_pending_tx(tx, &row.op_id)?;
            crate::coordination::sync_owner_wait_tx(tx,
                &format!("git:retention:{}",core::task_revision_digest(row.op_id.as_bytes())),
                retained_owner_wait(pending).as_ref(),now)?;
            terminal.map(|state| {
                let mut data=json!({"artifact_id":row.id,"op_id":row.op_id,"task_id":row.task,"state":state});
                // A lost pin is the visible signal of a vanished ref.
                if matches!(outcome, GitRemovalOutcome::Lost) {
                    data["reference"]=json!(row.reference);
                    data["oid"]=json!(row.oid);
                }
                crate::insert_daemon_event(tx,now,
                    if row.task.is_some() {"task.artifact_removed"} else {"artifact.removed"},"cleanup",None,None,data)
            }).transpose()
        })
    }

    /// Rearm the exact parked project on the same registration transaction.
    /// The origin sweep rows of every project re-arm too: one changed
    /// registration may restore the origin any of them reads.
    /// Run the original publication/custody verifier before any Git I/O.
    pub(crate) fn rearm_publication_registration_tx(
        tx: &Transaction<'_>,
        project: &str,
        now: i64,
    ) -> Result<bool> {
        let rearmed = db!(tx.execute(
            "UPDATE git_resources
             SET body=json_remove(json_set(body,'$.due_at',?2),'$.parked','$.parked_project')
             WHERE json_valid(body) AND json_extract(body,'$.kind')='remote_branch'
               AND cleanup_state='retained' AND json_extract(body,'$.parked')='publication_registration'
               AND json_extract(body,'$.parked_project')=?1",
            params![project, now],
        ));
        let swept = db!(tx.execute(
            "UPDATE git_resources SET body=json_remove(json_set(body,'$.due_at',?1),'$.parked')
             WHERE json_valid(body)
               AND cleanup_state='retained' AND json_extract(body,'$.parked')='origin_sweep'",
            params![now],
        ));
        Ok(rearmed + swept > 0)
    }

    /// Re-arm parked rows whose deciding input just landed: an integration
    /// commit that recorded a new merged_oid re-arms that repository's
    /// merge-proof parks; a settings save, mode restore or boot re-arms
    /// every not-allowed park. The rows keep their Owner wait and go due.
    pub(crate) fn rearm_parked_git_resources_tx(
        tx: &Transaction<'_>,
        common: Option<&str>,
        parked: GitParkReason,
        now: i64,
    ) -> Result<usize> {
        Ok(db!(tx.execute(
            "UPDATE git_resources SET body=json_remove(json_set(body,'$.due_at',?3),'$.parked')
             WHERE json_valid(body)
               AND cleanup_state IN ('planned','live','removing','retained')
               AND json_extract(body,'$.parked')=?2
               AND (?1 IS NULL OR COALESCE(json_extract(body,'$.common'),'')=?1)",
            params![common, parked.as_str(), now]
        )))
    }

    pub fn rearm_parked_git_resources(
        &mut self,
        common: Option<&str>,
        parked: GitParkReason,
        now: i64,
    ) -> Result<usize> {
        self.task_write(|tx| Self::rearm_parked_git_resources_tx(tx, common, parked, now))
    }
}

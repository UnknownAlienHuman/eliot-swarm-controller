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
}

/// The deciding input a parked row waits for. Parked rows carry no due
/// instant; the matching input re-arms them instead of a fixed clock.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GitParkReason {
    MergeProof,
    NotAllowed,
}

impl GitParkReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MergeProof => "merge_proof",
            Self::NotAllowed => "not_allowed",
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

impl Store {
    pub fn track_task_archive(
        &mut self,
        workspace: &TaskWorkspaceCustody,
        reference: Option<&str>,
        oid: &str,
    ) -> Result<()> {
        let scope = &workspace.scope;
        let input = workspace
            .preparation
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing Task checkout"))?;
        self.task_write(|tx| {
            // The clean checkout tip can already be in main, without a new ref.
            db!(tx.execute(
                "UPDATE workspaces SET archive_oid=?2 WHERE archive_oid IS NULL AND phase='ready'
                 AND id=(SELECT workspace_id FROM task_attempts WHERE attempt_id=?1)",
                params![scope.attempt_id,oid]));
            let Some(reference) = reference else { return Ok(()) };
            let id = format!("git:{}:{}", scope.op_id, core::task_revision_digest(reference.as_bytes()));
            record_git_tx(tx,&id,&id,json!({
                "kind":"archive_ref","state":"planned","op_id":scope.op_id,
                "task":scope.task,"gen":scope.r#gen,"attempt":scope.attempt_id,
                "repo":input.repo_path,"common":input.repo_common_dir,"reference":reference,"oid":oid
            }))
        })
    }
}

// One worker slot per repository common directory. Rows without a recorded
// common share the empty slot instead of blocking every repository.
const GIT_COMMON_SQL: &str = "COALESCE(json_extract(a.body,'$.common'),'')";

// Workspace deletion and publication are separate authorities. A generation
// alone never proves that its writer or handoff has finished.
const RELEASED_GIT: &str = "FROM git_resources a WHERE json_valid(a.body)
    AND (json_extract(a.body,'$.task') IS NULL OR json_extract(a.body,'$.kind') IN ('archive_ref','cloud_ref'))
    AND a.cleanup_state IN ('planned','live','removing','retained')
    AND json_extract(a.body,'$.reference') IS NOT NULL
    AND CASE
      WHEN json_type(a.body,'$.branch')='object' THEN
        a.cleanup_state<>'planned' OR json_extract(a.body,'$.kind')='archive_ref'
      WHEN json_extract(a.body,'$.workspace') IS NOT NULL THEN NOT EXISTS (
        SELECT 1 FROM workspaces w WHERE w.worktree_path=json_extract(a.body,'$.workspace') AND w.phase<>'removed')
      WHEN json_extract(a.body,'$.kind')='archive_ref' THEN (EXISTS (
        SELECT 1 FROM task_attempts x JOIN workspaces w ON w.id=x.workspace_id
          WHERE x.attempt_id=json_extract(a.body,'$.attempt') AND w.phase='removed')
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

impl Store {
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
        let changed = db!(tx.execute(
            &format!(
                "UPDATE git_resources SET body=json_set(body,'$.state','removing','$.removal',?4,
                        '$.boot',?5,'$.armed',json('false'),'$.process',NULL)
                 WHERE id IN (SELECT a.id {RELEASED_GIT} AND a.id=?1 AND a.cleanup_state=?2
                  AND json_extract(a.body,'$.oid')=?3)"
            ),
            params![row.id, row.state, row.oid, op, boot]
        ));
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Git resource owner changed",
            ));
        }
        Ok(())
    }

    pub fn settle_git_removal(
        &mut self,
        row: &GitResource,
        outcome: &GitRemovalOutcome,
        now: i64,
    ) -> Result<Option<Event>> {
        self.task_write(|tx| {
            // Terminal states leave the released set, which only admits
            // planned/live/removing/retained. A terminal row drops its due
            // instant, wait and park marker with the same write.
            let terminal = match outcome {
                GitRemovalOutcome::Removed => Some("removed"),
                GitRemovalOutcome::Lost => Some("lost"),
                GitRemovalOutcome::Foreign => Some("foreign"),
                GitRemovalOutcome::Retained { .. } => None,
            };
            let changed = if let Some(state) = terminal {
                db!(tx.execute(
                    "UPDATE git_resources SET body=json_set(json_remove(body,'$.due_at','$.wait','$.parked','$.parked_project'),'$.state',?2)
                     WHERE json_valid(body) AND id=?1 AND json_extract(body,'$.oid')=?3
                       AND (cleanup_state=?4 OR cleanup_state='removing')",
                    params![row.id, state, row.oid, row.state]
                ))
            } else {
                let GitRemovalOutcome::Retained { wait, parked } = outcome else {unreachable!()};
                db!(tx.execute(
                    "UPDATE git_resources SET body=json_set(body,'$.state',CASE
                        WHEN json_extract(body,'$.armed') THEN 'removing'
                        WHEN cleanup_state='planned' AND json_type(body,'$.branch')='object' THEN 'planned'
                        ELSE 'retained' END,'$.due_at',?3,'$.wait',json(?2),'$.parked',?4)
                    WHERE json_valid(body) AND id=?1 AND json_extract(body,'$.oid')=?5
                      AND (cleanup_state=?6 OR cleanup_state='removing')",
                    params![row.id,encode_json(wait)?,wait.next_at_ms,parked.map(GitParkReason::as_str),row.oid,row.state]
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

// A bound checkout can pass to the next generation before its publications retire.
pub(crate) const TASK_REMOTE_RESOURCES: &str = "
    SELECT id, body, seq, generation, json_extract(body,'$.task') AS task_id
    FROM git_resources
    WHERE json_valid(body) AND cleanup_state IN ('live','removing','retained')
      AND json_extract(body,'$.kind') IN ('remote_branch','pull_request')
      AND json_extract(body,'$.reference') IN (
          'refs/heads/swarm/'||task_id||'-g'||generation, 'refs/heads/swarm/'||task_id)";

impl Store {
    /// Active remote branch and PR rows owned by one released Task Workspace.
    pub fn task_remote_resources(
        &self,
        workspace: &crate::task_attempts::TaskWorkspaceCustody,
    ) -> Result<Vec<GitResource>> {
        self.ensure_committed_reads()?;
        if workspace.attempt.role != core::AttemptRole::Executor {
            return Ok(Vec::new());
        }
        let scope = &workspace.scope;
        let mut stmt = db!(self.connection.prepare_cached(&format!(
            "SELECT json_set(body,'$.id',id) FROM ({TASK_REMOTE_RESOURCES})
             WHERE task_id=?1 AND generation=?2
             ORDER BY json_extract(body,'$.kind')='remote_branch',seq"
        )));
        let mut rows = db!(stmt.query(params![scope.task, scope.r#gen]));
        let mut resources = Vec::new();
        while let Some(row) = db!(rows.next()) {
            let raw: String = db!(row.get(0));
            resources.push(serde_json::from_str(&raw).map_err(|_| {
                Error::new(ErrorCode::SourceIntegrity, "Git resource row cannot decode")
            })?);
        }
        Ok(resources)
    }
}

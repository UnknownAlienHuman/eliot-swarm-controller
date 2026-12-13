//! Read the integration journal for the next executor's Workspace and instructions.
use super::*;

/// The rejected Candidate and the main commit its next executor must integrate.
pub struct TaskIntegrationRework {
    pub rejected_commit: String,
    pub required_base: String,
    pub source: CommandScope,
    port: Option<ConflictPort>,
    pub(crate) original_base: String,
    pub(crate) common_dir: String,
}

/// The executor's original range can differ from the integrator's rebuilt Candidate.
pub struct ConflictPort {
    pub branch: String,
    pub repository_id: Option<u64>,
    pub tip: String,
    base: String,
}

impl TaskIntegrationRework {
    pub fn starts_on_main(&self) -> bool {
        self.port.is_some()
    }

    pub fn workspace_seed(&self) -> &str {
        if self.starts_on_main() {
            &self.required_base
        } else {
            &self.rejected_commit
        }
    }

    pub fn port_instructions(&self) -> Option<(&ConflictPort, String)> {
        let port = self.port.as_ref()?;
        let instructions = format!(
            "merge_test conflict against main at {}. Port any remaining changes from branch {} \
             (generation {}, commits {}..{}) onto this base. Resolve the conflicting edits, \
             preserve main's changes and commit the corrected result on this generation's branch. \
             Do not reset to the rejected tip.",
            self.required_base, port.branch, self.source.r#gen, port.base, port.tip,
        );
        Some((port, instructions))
    }

    pub fn seed_handoff(&self, pinned_base: Option<&str>) -> Option<TaskWorkspaceHandoff> {
        if self.starts_on_main() {
            return None;
        }
        Some(TaskWorkspaceHandoff {
            source: self.source.clone(),
            source_revision: self.source.rev,
            tip: self.rejected_commit.clone(),
            comparison_base: pinned_base?.to_owned(),
        })
    }
}

pub(crate) fn task_integration_rework_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<TaskIntegrationRework>> {
    scope.validate()?;
    type RejectedStep = (i64, String, String, String, String, String, bool);
    let row: Option<RejectedStep> = db!(conn
        .query_row(
            "SELECT s.gen, s.common_dir, s.observed_oid, json_extract(s.input,'$.base'),
                    json_extract(s.input,'$.commit'), json_extract(s.input,'$.author'), s.outcome='conflict'
             FROM integration_steps s JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev
             WHERE s.task_id=?1 AND s.rev=?2 AND s.gen<?3 AND t.gen=?3
               AND a.attempt_id=?4 AND a.role='executor'
               AND s.kind='merge_test' AND s.state='failed' AND s.outcome IN ('rejected','conflict')
               AND s.observed_oid IS NOT NULL
             ORDER BY s.gen DESC, s.updated_at DESC, s.id DESC LIMIT 1",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
            |row| Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
            )),
        )
        .optional());
    let Some((
        generation,
        common_dir,
        required_base,
        original_base,
        rejected_commit,
        source,
        conflict,
    )) = row
    else {
        return Ok(None);
    };
    if analysis::restart_clean_applied_on(conn, scope, generation)? {
        return Ok(None);
    }
    let source: CommandScope = runtime::decode_runtime_json(&source)?;
    if source.validate().is_err()
        || source.task != scope.task
        || source.rev != scope.rev
        || source.r#gen != generation
        || [&original_base, &rejected_commit, &required_base]
            .into_iter()
            .any(|oid| !core::api::is_git_oid(oid) || oid.len() != required_base.len())
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Rejected merge test is missing its exact Candidate and main OIDs",
        ));
    }
    let (source, port) = if conflict {
        let (executor, port) = conflict_port_on(conn, &source, &original_base, &rejected_commit)?;
        (executor, Some(port))
    } else {
        (source, None)
    };
    Ok(
        (original_base != required_base).then_some(TaskIntegrationRework {
            rejected_commit,
            port,
            source,
            original_base,
            required_base,
            common_dir,
        }),
    )
}

fn conflict_port_on(
    conn: &Connection,
    source: &CommandScope,
    base: &str,
    tip: &str,
) -> Result<(CommandScope, ConflictPort)> {
    let invalid = || {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Conflict port blocked: cannot verify the original executor range and retained result",
        )
    };
    // Each successful rebuild records its input and replaces the operation id
    // with the step id. Follow only matching outputs back to the executor.
    let row: Option<(String, String, String, String)> = db!(conn
        .query_row(
            "WITH RECURSIVE port(author,base,tip) AS (
                 VALUES (?1,?2,?3)
                 UNION
                 SELECT json_extract(s.input,'$.author'), json_extract(s.input,'$.base'),
                        json_extract(s.input,'$.commit')
                 FROM port p JOIN integration_steps s ON s.id=json_extract(p.author,'$.op_id')
                 WHERE s.task_id=json_extract(p.author,'$.task') AND s.rev=json_extract(p.author,'$.rev')
                   AND s.gen=json_extract(p.author,'$.gen')
                   AND s.kind='merge_test' AND s.state='done' AND s.outcome='rebased'
                   AND s.admissions IS NOT NULL AND s.observed_oid=p.base AND s.new_oid=p.tip
             )
             SELECT p.author,p.base,p.tip,json_extract(a.route_binding_json,'$.harness')
             FROM port p JOIN task_attempts a ON a.task_id=json_extract(p.author,'$.task')
               AND a.gen=json_extract(p.author,'$.gen') AND a.attempt_id=json_extract(p.author,'$.attempt_id')
               AND a.authorized_rev=json_extract(p.author,'$.rev') AND a.role='executor'
             WHERE NOT EXISTS (SELECT 1 FROM integration_steps s WHERE s.id=json_extract(p.author,'$.op_id'))",
            params![encode_json(source)?, base, tip],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional());
    let (author, base, tip, harness) = row.ok_or_else(invalid)?;
    let executor: CommandScope = runtime::decode_runtime_json(&author)?;
    // A rebuild may replace the operation, never the owning Attempt.
    if executor.task != source.task
        || executor.rev != source.rev
        || executor.r#gen != source.r#gen
        || executor.attempt_id != source.attempt_id
        || !core::api::is_git_oid(&base)
        || !core::api::is_git_oid(&tip)
        || base.len() != tip.len()
    {
        return Err(invalid());
    }
    // A missing cloud receipt must never be interpreted as a local launch.
    let (branch, repository_id) = if harness == "copilot" {
        let receipt = load_remote_runtime_on(conn, &executor)?.ok_or_else(invalid)?;
        if receipt.state_class != RemoteProviderStateClass::TerminalOk
            || receipt.orphan
            || receipt.terminal_id.is_none()
            || receipt.result_oid.as_deref() != Some(&tip)
        {
            return Err(invalid());
        }
        let branch = receipt
            .result_branch
            .filter(|name| !name.is_empty())
            .ok_or_else(invalid)?;
        (branch, Some(receipt.repository_id))
    } else {
        let branch = workspace_binding_on(conn, &executor)?
            .and_then(|binding| binding.branch)
            .unwrap_or_else(|| executor.workspace_branch(AttemptRole::Executor));
        (branch, None)
    };
    Ok((
        executor,
        ConflictPort {
            branch,
            repository_id,
            base,
            tip,
        },
    ))
}

// Keep the admitted route and repository. A conflict leaves the source branch
// intact for porting, so the replacement uses its own generation branch.
pub(super) fn workspace_binding_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<TaskLaunchBinding>> {
    let Some(mut binding) = crate::tasks::task_launch_binding_on(conn, &scope.task)? else {
        return Ok(None);
    };
    if scope.r#gen > 1 && (binding.branch.is_some() || binding.base_oid.is_some()) {
        let pin: Option<(i64, String)> = db!(conn
            .query_row(
                "SELECT gen,observed_oid FROM integration_steps WHERE task_id=?1 AND rev=?2
                 AND gen<?3 AND kind='merge_test' AND state='failed' AND outcome='conflict'
                 ORDER BY gen DESC,updated_at DESC,id DESC LIMIT 1",
                params![scope.task, scope.rev, scope.r#gen],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional());
        if let Some((generation, base)) = pin
            && !analysis::restart_clean_applied_on(conn, scope, generation)?
        {
            binding.branch = None;
            binding.base_oid = Some(base);
        }
    }
    Ok(Some(binding))
}

impl Store {
    pub fn task_workspace_binding(
        &self,
        scope: &CommandScope,
    ) -> Result<Option<TaskLaunchBinding>> {
        self.ensure_committed_reads()?;
        workspace_binding_on(&self.connection, scope)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Generation 1 was local. Generation 2 supplied the result, which the
    // integrator rebuilt twice before the conflict sent it to generation 3.
    fn conflict(harness: &str) -> (Connection, CommandScope, CommandScope) {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE tasks(id,rev,gen);
             INSERT INTO tasks VALUES ('T',1,3);
             CREATE TABLE task_attempts(task_id,authorized_rev,gen,attempt_id,role,route_binding_json);
             CREATE TABLE task_analysis_subjects(task_id,gen,closed_at,verdict,analyst_attempt_id);
             CREATE TABLE events(kind,ts,data);
             CREATE TABLE task_admissions(id,task_id,method,receipt);
             CREATE TABLE integration_steps(id PRIMARY KEY,task_id,rev,gen,common_dir,kind,state,
                 outcome,input,observed_oid,new_oid,admissions,updated_at);
             CREATE TABLE task_remote_runtimes(op_id,swarm_task_id,rev,gen,attempt_id,scope_json,
                 vendor,repository_owner,repository_name,repository_id,forge_binding,account_id,
                 launch_marker,task_id,session_id,poll_cursor,last_observation,provider_state,
                 state_class,orphan,orphan_reason,terminal_id,next_poll_at_ms,result_branch,
                 result_oid,updated_at_ms);",
        ).unwrap();
        db.execute(
            "INSERT INTO task_attempts VALUES
                ('T',1,1,'first','executor',json_object('harness','local')),
                ('T',1,2,'owner','executor',json_object('harness',?1)),
                ('T',1,3,'next','executor',json_object('harness','local'))",
            [harness],
        )
        .unwrap();
        let executor = CommandScope {
            task: "T".into(),
            rev: 1,
            r#gen: 2,
            attempt_id: "owner".into(),
            op_id: "start".into(),
        };
        let mut author = executor.clone();
        for (id, base, tip, main, rebuilt) in [
            ("build1", "a", "b", "c", Some("d")),
            ("build2", "c", "d", "e", Some("f")),
            ("conflict", "e", "f", "1", None),
        ] {
            let input =
                serde_json::json!({"author":author,"base":base.repeat(40),"commit":tip.repeat(40)});
            db.execute(
                "INSERT INTO integration_steps VALUES (?1,'T',1,2,'repo','merge_test',
                   iif(?4 IS NULL,'failed','done'),iif(?4 IS NULL,'conflict','rebased'),?2,?3,?4,'{}',1)",
                params![id,input.to_string(),main.repeat(40),rebuilt.map(|oid| oid.repeat(40))],
            ).unwrap();
            author.op_id = id.into();
        }
        let next = CommandScope {
            op_id: "retry".into(),
            r#gen: 3,
            attempt_id: "next".into(),
            ..executor.clone()
        };
        (db, executor, next)
    }

    #[test]
    fn cloud_port_uses_original_provider_head_after_rebuilds() {
        let (db, executor, next) = conflict("copilot");
        assert!(task_integration_rework_on(&db, &next).is_err());
        db.execute(
            "INSERT INTO task_remote_runtimes VALUES ('start','T',1,2,'owner',?1,
                'provider','org','repo',17,'forge','account','marker','task','session',1,
                NULL,NULL,'terminal_ok',0,NULL,'terminal',0,'copilot/resolve-order',?2,1)",
            params![encode_json(&executor).unwrap(), "b".repeat(40)],
        )
        .unwrap();
        let work = task_integration_rework_on(&db, &next).unwrap().unwrap();
        assert_eq!(work.source, executor);
        assert_eq!(work.rejected_commit, "f".repeat(40));
        assert_eq!(work.workspace_seed(), "1".repeat(40));
        let (port, text) = work.port_instructions().unwrap();
        assert_eq!(port.repository_id, Some(17));
        assert_eq!(port.tip, "b".repeat(40));
        assert!(text.contains("branch copilot/resolve-order"));
        assert!(text.contains(&format!("{}..{}", "a".repeat(40), "b".repeat(40))));
        assert!(!text.contains("swarm/T-g2"));
        db.execute(
            "UPDATE task_remote_runtimes SET result_oid=?1",
            ["f".repeat(40)],
        )
        .unwrap();
        assert!(task_integration_rework_on(&db, &next).is_err());
    }

    #[test]
    fn local_port_keeps_the_executor_branch_and_original_range() {
        let (db, _, next) = conflict("local");
        let work = task_integration_rework_on(&db, &next).unwrap().unwrap();
        let (port, text) = work.port_instructions().unwrap();
        assert_eq!(port.repository_id, None);
        assert_eq!(port.branch, "swarm/T-g2");
        assert_eq!(port.tip, "b".repeat(40));
        assert!(text.contains("branch swarm/T-g2 (generation 2"));
        assert!(text.contains(&format!("{}..{}", "a".repeat(40), "b".repeat(40))));
    }
}

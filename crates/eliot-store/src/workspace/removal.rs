use super::*;

/// Resolve a durable, workspace-scoped worktree removal fence. The retained
/// command row catches accepted/queued removals before dispatch has written a
/// workspace marker; the marker preserves exact readback for dispatched and
/// legacy rows.
pub(crate) fn workspace_removal_fence_tx(
    connection: &Connection,
    agent_num: i64,
    workspace: &WorkspacePreparation,
) -> Result<Option<String>> {
    if parse_agent_id(&workspace.agent)? != agent_num {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "workspace removal fence belongs to another Agent",
        ));
    }

    let marker = workspace
        .outcome
        .as_ref()
        .filter(|outcome| outcome["stage"] == "removal");
    let marker_command_id = marker
        .and_then(|outcome| outcome["command_id"].as_str())
        .map(str::to_owned);
    if marker.is_some() && marker_command_id.is_none() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "workspace removal marker has no exact command ID",
        ));
    }

    if let Some(command_id) = marker_command_id.as_deref()
        && let Some(command) = load_command_record(connection, command_id)?
    {
        if command.target != Some(agent_num)
            || command.command.verb != "worktree.remove"
            || command
                .command
                .args
                .get("target_generation")
                .is_some_and(|generation| generation.as_i64() != Some(workspace.target_generation))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "workspace removal marker does not match its exact command scope",
            ));
        }
        match command.state {
            CommandState::Accepted
            | CommandState::Queued
            | CommandState::Dispatched
            | CommandState::Unknown => return Ok(Some(command_id.to_owned())),
            CommandState::Applied if workspace.phase == WorkspacePhase::Removed => {
                return Ok(Some(command_id.to_owned()));
            }
            CommandState::Applied => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "applied worktree removal does not match the retained workspace phase",
                ));
            }
            CommandState::Failed
                if command
                    .command
                    .outcome
                    .as_ref()
                    .is_some_and(worktree_failure_may_have_effect)
                    || marker.is_some_and(worktree_failure_may_have_effect) =>
            {
                return Ok(Some(command_id.to_owned()));
            }
            CommandState::Rejected | CommandState::Failed | CommandState::Cancelled
                if matches!(
                    workspace.phase,
                    WorkspacePhase::Removing | WorkspacePhase::Unknown | WorkspacePhase::Removed
                ) =>
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "settled worktree removal does not match the retained workspace phase",
                ));
            }
            CommandState::Rejected | CommandState::Failed | CommandState::Cancelled => {}
        }
    } else if let Some(command_id) = marker_command_id
        && !(matches!(
            workspace.phase,
            WorkspacePhase::Ready | WorkspacePhase::Failed
        ) && marker.is_some_and(|marker| {
            marker["result"]["state"] == "failed" && !worktree_failure_may_have_effect(marker)
        }))
    {
        // A retained marker can prove a refusal after command pruning.
        // Missing or uncertain settlement stays fenced.
        return Ok(Some(command_id));
    }

    let mut statement = connection
        .prepare(
            "SELECT id, generation, args, state, outcome FROM commands
             WHERE target = ?1 AND verb = 'worktree.remove'
               AND state IN ('accepted', 'queued', 'dispatched', 'unknown', 'failed')
             ORDER BY created_at, id",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([agent_num], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        })
        .map_err(sql_error!())?;
    for retained in rows {
        let (command_id, generation, args, state, outcome) = retained.map_err(sql_error!())?;
        if state == "failed" {
            let outcome = outcome.as_deref().map(decode_json).transpose()?;
            if !outcome
                .as_ref()
                .is_some_and(worktree_failure_may_have_effect)
            {
                continue;
            }
        }
        let args: Value = serde_json::from_str(&args).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "retained worktree removal arguments are invalid",
            )
        })?;
        match args.get("target_generation") {
            Some(value) => {
                let target_generation = value.as_i64().ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "retained worktree removal has an invalid target generation",
                    )
                })?;
                if target_generation == workspace.target_generation {
                    return Ok(Some(command_id));
                }
            }
            None if generation == Some(workspace.target_generation) => {
                // Older commands without a target_generation argument are
                // scoped by their retained command generation.
                return Ok(Some(command_id));
            }
            None => {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!("legacy worktree removal {command_id} has no exact workspace scope"),
                ));
            }
        }
    }

    Ok(None)
}

fn worktree_failure_may_have_effect(outcome: &Value) -> bool {
    let dispatched = outcome
        .get("native_git_write_dispatched")
        .and_then(Value::as_bool);
    let result = outcome.get("result").unwrap_or(outcome);
    dispatched == Some(true)
        || (dispatched.is_none()
            && matches!(
                result["code"].as_str(),
                Some("platform_io" | "store_io" | "source_integrity")
            ))
}

impl Store {
    pub fn worktree_failure_may_have_effect(outcome: &Value) -> bool {
        worktree_failure_may_have_effect(outcome)
    }

    /// The same retained refusal drives both the reconciliation hint and Inbox.
    /// This never resolves an effect or replaces the admission fence.
    pub fn failed_worktree_removal(
        &self,
        workspace: &WorkspacePreparation,
    ) -> Result<Option<String>> {
        let Some(marker) = &workspace.outcome else {
            return Ok(None);
        };
        Self::failed_worktree_removal_on(
            &self.connection,
            parse_agent_id(&workspace.agent)?,
            workspace.target_generation,
            &workspace.start_command_id,
            marker,
        )
    }

    pub(crate) fn failed_worktree_removal_on(
        conn: &Connection,
        agent: i64,
        generation: i64,
        start: &str,
        marker: &Value,
    ) -> Result<Option<String>> {
        // Older markers omit the two scope fields. Never ignore a mismatch.
        if marker["stage"] != "removal"
            || marker["result"]["state"] != "failed"
            || marker.get("start_command_id").is_some_and(|v| v != start)
            || marker.get("generation").is_some_and(|v| v != generation)
        {
            return Ok(None);
        }
        let Some(id) = marker["command_id"].as_str() else {
            return Ok(None);
        };
        let Some(record) = load_command_record(conn, id)? else {
            return Ok(None);
        };
        let cmd = record.command;
        // Admission freezes the workspace in args. The command generation
        // belongs to the Agent and only scopes older commands without args.
        let target = match cmd.args.get("target_generation") {
            Some(value) => value.as_i64(),
            None => cmd.generation,
        };
        let exact = record.target == Some(agent)
            && cmd.verb == "worktree.remove"
            && cmd.state == CommandState::Failed
            && target == Some(generation);
        let uncertain = worktree_failure_may_have_effect(marker)
            || cmd
                .outcome
                .as_ref()
                .is_some_and(worktree_failure_may_have_effect);
        Ok((exact && uncertain).then_some(cmd.id))
    }
}

pub(crate) fn require_workspace_owner_deletable(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    if let Some(workspace) = load_workspace(tx, parse_agent_id(&agent.id)?)?
        && workspace.phase != WorkspacePhase::Removed
    {
        cleanup::require_workspace_unreserved(
            tx,
            &workspace.worktree_path,
            Some(&workspace.repo_common_dir),
        )?;
        if project_assignment::workspace_path_bound(tx, &workspace.worktree_path)? {
            return Err(Error::new(
                ErrorCode::WorkspacePathBound,
                "worktree is bound to a current project assignment",
            ));
        }
        if workspace_has_borrowers(tx, Some(&agent.id), &workspace.worktree_path)? {
            return Err(Error::new(
                ErrorCode::WorkspaceHasBorrowers,
                "another nonterminal Agent references this worktree or a descendant",
            ));
        }
    }
    Ok(())
}

pub(crate) fn workspace_has_borrowers(
    connection: &Connection,
    owner: Option<&str>,
    path: &str,
) -> Result<bool> {
    workspace_has_writers(connection, owner, path, managed_path_contains)
}

pub(crate) fn workspace_has_writers(
    connection: &Connection,
    owner: Option<&str>,
    path: &str,
    conflicts: fn(&str, &str) -> bool,
) -> Result<bool> {
    let mut statement = connection
        .prepare(
            "SELECT workspace FROM agents WHERE (?1 IS NULL OR id <> ?1) AND workspace IS NOT NULL
             AND state IN ('created','starting','idle','busy','waiting','unknown')",
        )
        .map_err(sql_error!())?;
    let borrowers = statement
        .query_map([owner.map(parse_agent_id).transpose()?], |row| {
            row.get::<_, String>(0)
        })
        .map_err(sql_error!())?;
    for borrower in borrowers {
        if conflicts(path, &borrower.map_err(sql_error!())?) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn require_no_unsettled_workspace_writer(
    connection: &Connection,
    owner: &Agent,
) -> Result<()> {
    if let Some(path) = &owner.workspace
        && cleanup::workspace_has_unknown_native_session(connection, owner, path)?
    {
        return Err(Error::new(
            ErrorCode::NativeSessionKept,
            "Unresolved native session custody still requires this workspace",
        ));
    }
    // A terminal Agent row does not settle retained process or publisher
    // evidence. The existing Git observer drains separately before cleanup.
    if let Some(blocker) = crate::agent_custody::custody_blocker_tx(
        connection,
        parse_agent_id(&owner.id)?,
        false,
        None,
    )? && !blocker.unknown_artifact
    {
        // The shared query puts process/source blockers ahead of artifacts.
        return Err(Error::new(ErrorCode::CustodyUnproven, blocker.detail));
    }
    Ok(())
}

pub(crate) fn require_workspace_removable(
    connection: &Connection,
    agent: &Agent,
    workspace: &WorkspacePreparation,
    now: i64,
    fresh_refusal: bool,
) -> Result<()> {
    cleanup::require_workspace_unreserved(
        connection,
        &workspace.worktree_path,
        Some(&workspace.repo_common_dir),
    )?;
    // A worktree bound to a current project assignment is never removed,
    // borrowed or not: release the assignment first.
    if assignment_overlaps_workspace(connection, &workspace.worktree_path)? {
        return Err(Error::new(
            ErrorCode::Busy,
            "worktree is bound to a current project assignment",
        ));
    }
    if !agent.is_terminal()
        || agent.active_turn.is_some()
        || !matches!(
            workspace.phase,
            WorkspacePhase::Ready | WorkspacePhase::Failed
        )
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "worktree removal requires a terminal owner and a settled preparation",
        ));
    }
    let start = load_command_record(connection, &workspace.start_command_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "workspace start command is missing",
        )
    })?;
    if matches!(start.state, CommandState::Accepted | CommandState::Queued) {
        return Err(Error::new(
            ErrorCode::Busy,
            "cancel the pending start before removing its workspace",
        ));
    }
    require_no_unsettled_workspace_writer(connection, agent)?;
    crate::work_truth::require_workspace_agents_idle(
        connection,
        &workspace.worktree_path,
        Some(parse_agent_id(&agent.id)?),
    )?;
    if !fresh_refusal && workspace_quiet_until(connection, agent, workspace)? > now {
        return Err(Error::new(
            ErrorCode::Busy,
            "worktree has not been quiet for the required removal period",
        ));
    }
    // Exclude only the owner. Task workspaces have a NULL agent.
    let mut sources = connection
        .prepare(
            "SELECT agent,repo_path FROM workspaces
             WHERE agent IS NOT ?1 AND phase <> 'removed' ORDER BY agent",
        )
        .map_err(sql_error!())?;
    let sources = sources
        .query_map([parse_agent_id(&agent.id)?], |row| {
            Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?;
    for source in sources {
        let (dependent, source) = source.map_err(sql_error!())?;
        if managed_path_contains(&workspace.worktree_path, &source) {
            let message = match dependent {
                Some(dependent) => format!(
                    "another retained worktree depends on this source repository; preserve its work and run swarm worktree remove a{dependent} first"
                ),
                None => "A retained Task workspace depends on this source repository. Wait for Task workspace cleanup before removing this worktree.".to_owned(),
            };
            return Err(Error::new(ErrorCode::Busy, message));
        }
    }
    let mut inputs = connection
        .prepare(
            "SELECT w.frozen_setup, w.setup_index FROM workspaces w
         JOIN commands c ON c.id = w.start_command_id
         WHERE w.phase <> 'removed' AND w.setup_index < json_array_length(w.frozen_setup)
           AND c.state IN ('accepted','queued','dispatched','unknown')",
        )
        .map_err(sql_error!())?;
    let inputs = inputs
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })
        .map_err(sql_error!())?;
    for input in inputs {
        let (setup, index) = input.map_err(sql_error!())?;
        let setup: Vec<core::WorkspaceSetup> = serde_json::from_str(&setup).map_err(|error| {
            Error::new(
                ErrorCode::Internal,
                format!("invalid retained setup input: {error}"),
            )
        })?;
        let index = usize::try_from(index)
            .map_err(|_| Error::new(ErrorCode::Internal, "invalid retained setup index"))?;
        if index > setup.len() {
            return Err(Error::new(
                ErrorCode::Internal,
                "retained setup index exceeds input length",
            ));
        }
        for entry in setup.iter().skip(index) {
            let referenced =
                managed_path_contains(&workspace.worktree_path, &entry.program.canonical_path)
                    || entry.args.iter().any(|arg| match arg {
                        WorkspaceSetupArg::File(file) => {
                            managed_path_contains(&workspace.worktree_path, &file.canonical_path)
                        }
                        WorkspaceSetupArg::Literal(_) => false,
                    });
            if referenced {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "pending setup retains a declared input inside this worktree",
                ));
            }
        }
    }
    Ok(())
}

pub(crate) const WORKSPACE_REMOVAL_QUIET_MS: i64 = 60_000;

pub(crate) fn assignment_overlaps_workspace(connection: &Connection, path: &str) -> Result<bool> {
    let mut statement = connection
        .prepare("SELECT workspace_path FROM project_assignments WHERE workspace_path IS NOT NULL")
        .map_err(sql_error!())?;
    let paths = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    for assignment_path in paths {
        let assignment_path = assignment_path.map_err(sql_error!())?;
        if managed_path_contains(path, &assignment_path)
            || managed_path_contains(&assignment_path, path)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn workspace_quiet_until(
    connection: &Connection,
    owner: &Agent,
    workspace: &WorkspacePreparation,
) -> Result<i64> {
    let mut latest = terminal_agent_ended_at(
        connection,
        parse_agent_id(&owner.id)?,
        owner.generation,
        owner.updated_at,
    )?;
    let mut statement = connection
        .prepare("SELECT id, workspace, state, generation, updated_at FROM agents WHERE id <> ?1 AND workspace IS NOT NULL")
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([parse_agent_id(&owner.id)?], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (agent, path, state, generation, updated_at) = row.map_err(sql_error!())?;
        if managed_path_contains(&workspace.worktree_path, &path)
            || managed_path_contains(&path, &workspace.worktree_path)
        {
            if !matches!(state.as_str(), "stopped" | "failed" | "lost") {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "a borrower has no terminal quiet period",
                ));
            }
            latest = latest.max(terminal_agent_ended_at(
                connection, agent, generation, updated_at,
            )?);
        }
    }
    latest
        .checked_add(WORKSPACE_REMOVAL_QUIET_MS)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "worktree quiet-period timestamp overflowed",
            )
        })
}

fn terminal_agent_ended_at(
    connection: &Connection,
    agent: i64,
    generation: i64,
    updated_at: i64,
) -> Result<i64> {
    // The terminal projection is conservative when retention pruned the end
    // event or the vendor timestamp predates the Store's committed end.
    connection
        .query_row(
            "SELECT MAX(?3, COALESCE(MAX(ts), ?3)) FROM events WHERE agent=?1 AND generation=?2
             AND kind IN ('session.ended','agent.stopped','agent.failed','agent.lost')",
            params![agent, generation, updated_at],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

impl Store {
    pub fn terminal_agent_end_time(&self, agent: &Agent) -> Result<i64> {
        self.ensure_committed_reads()?;
        terminal_agent_ended_at(
            &self.connection,
            parse_agent_id(&agent.id)?,
            agent.generation,
            agent.updated_at,
        )
    }

    /// Return the retained preparation only when its durable Agent facts pass
    /// the same removal eligibility gate used by `worktree.remove` admission.
    pub fn workspace_removal_eligibility(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<WorkspacePreparation> {
        self.ensure_committed_reads()?;
        let id = parse_agent_id(agent)?;
        let preparation = load_workspace(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "managed workspace was not found"))?;
        let owner = load_agent_by_num(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace owner was not found"))?;
        if let Some(command_id) = workspace_removal_fence_tx(&self.connection, id, &preparation)? {
            return Err(Error::new(
                ErrorCode::PriorCleanupAttempt,
                format!("worktree removal {command_id} already owns this workspace scope"),
            ));
        }
        require_workspace_removable(&self.connection, &owner, &preparation, now, false)?;
        Ok(preparation)
    }
}

#[cfg(test)]
#[test]
fn archived_worktree_keeps_its_fenced_removal_visible() {
    use eliot_core::api::OwnerInboxKind;

    crate::store_regression_tests::register_test_harness_metadata();
    let path = std::env::temp_dir().join(format!("swarm-removal-{}.db", ulid::Ulid::generate()));
    let store = Store::open(&path).unwrap();
    let db = &store.connection;
    // A legacy removal lacks start_command_id and generation on the marker.
    db.execute_batch(
        r#"INSERT INTO agents(id,generation,project,harness,profile,profile_snapshot,
               state,origin,observe_only,depth,control,created_at,updated_at,chat,project_scope,archived)
           VALUES(1,2,'fixture','fixture','fixture','{}','stopped','native',0,0,'self',10,10,0,'fixture',1);
           INSERT INTO commands(id,principal,method,payload_digest,target,generation,verb,
               args,state,outcome,created_at,updated_at,config_revision)
           VALUES('start','owner','command.submit',zeroblob(32),1,2,'launch','{}','applied',NULL,10,10,0),
                 ('remove','owner','command.submit',zeroblob(32),1,2,'worktree.remove',
                  '{"target_generation":2}','failed',
                  '{"stage":"removal","command_id":"remove","native_git_write_dispatched":true,
                    "result":{"state":"failed","code":"unavailable"}}',20,20,0);
           INSERT INTO workspaces(id,agent,target_generation,start_command_id,project,repo_path,repo_common_dir,
               requested_branch,base_oid,worktree_path,frozen_setup,phase,updated_at,outcome)
           SELECT 'agent:1',1,2,'start','fixture','repo','common','branch','base','path','[]','ready',20,outcome
           FROM commands WHERE id='remove';
           INSERT INTO artifacts(id,agent,generation,path,body,seq,custody_namespace)
           VALUES('tree',1,2,'path','{"kind":"worktree","state":"registered"}',1,
               (SELECT namespace FROM custody_binding WHERE singleton=1));"#,
    ).unwrap();
    let read = || {
        let workspace = store.get_workspace("a1").unwrap().unwrap();
        let id = store.failed_worktree_removal(&workspace).unwrap();
        let item = crate::owner_inbox::project_item(
            db,
            OwnerInboxKind::Stuck,
            "worktree-removal:a1:g2",
            30,
        )
        .unwrap();
        (id, item)
    };
    let (id, item) = read();
    assert_eq!(id.as_deref(), Some("remove"));
    let item = item.unwrap();
    assert!(item.outcome_unknown && item.blocks_work);
    assert_eq!(item.choices.len(), 1);
    assert_eq!(item.choices[0].method, "command.get");
    assert_eq!(item.choices[0].args["id"], "remove");
    db.execute(
        r#"UPDATE commands SET args='{"target_generation":1}' WHERE id='remove'"#,
        [],
    )
    .unwrap();
    assert!(matches!(read(), (None, None)));
    db.execute(
        r#"UPDATE commands SET generation=1, args='{"target_generation":2}' WHERE id='remove'"#,
        [],
    )
    .unwrap();
    assert!(matches!(read(), (Some(_), Some(_))));
    db.execute("UPDATE commands SET args='{}' WHERE id='remove'", [])
        .unwrap();
    assert!(matches!(read(), (None, None)));
    db.execute("UPDATE commands SET generation=2 WHERE id='remove'", [])
        .unwrap();
    assert!(matches!(read(), (Some(_), Some(_))));
    db.execute_batch(
        "UPDATE commands SET outcome=json_set(outcome,'$.native_git_write_dispatched',json('false')) WHERE id='remove';
         UPDATE workspaces SET outcome=(SELECT outcome FROM commands WHERE id='remove') WHERE agent=1;"
    ).unwrap();
    assert!(matches!(read(), (None, None)));
    drop(store);
    std::fs::remove_file(path).unwrap();
}

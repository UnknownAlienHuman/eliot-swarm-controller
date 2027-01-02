use super::*;

pub(crate) fn workspace_removal_fence_tx(
    connection: &Connection,
    agent: i64,
) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT id FROM commands WHERE target=?1 AND verb='worktree.remove'
        AND state IN ('accepted','queued','dispatched') LIMIT 1",
            [agent],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

pub(crate) fn require_workspace_owner_deletable(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    if let Some(workspace) = load_workspace(tx, parse_agent_id(&agent.id)?)?
        && workspace.phase != WorkspacePhase::Removed
    {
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
    // A terminal Agent row does not settle retained process or publisher
    // evidence. The existing Git observer drains separately before cleanup.
    if let Some(blocker) = crate::agent_custody::custody_blocker_tx(
        connection,
        parse_agent_id(&owner.id)?,
        false,
        None,
    )? {
        return Err(Error::new(ErrorCode::Busy, blocker.detail));
    }
    Ok(())
}

pub(crate) fn require_workspace_removable(
    connection: &Connection,
    agent: &Agent,
    workspace: &WorkspacePreparation,
) -> Result<()> {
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
            "SELECT w.frozen_setup FROM workspaces w
         JOIN commands c ON c.id = w.start_command_id
         WHERE w.phase='creating' AND json_array_length(w.frozen_setup)>0
           AND c.state IN ('accepted','queued','dispatched')",
        )
        .map_err(sql_error!())?;
    let inputs = inputs
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    for input in inputs {
        let setup = input.map_err(sql_error!())?;
        let setup: Vec<core::WorkspaceSetup> = serde_json::from_str(&setup).map_err(|error| {
            Error::new(
                ErrorCode::Internal,
                format!("invalid retained setup input: {error}"),
            )
        })?;
        for entry in &setup {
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

pub(crate) fn assignment_overlaps_workspace(connection: &Connection, path: &str) -> Result<bool> {
    let mut statement = connection
        .prepare("SELECT workspace_path FROM projects WHERE workspace_path IS NOT NULL")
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

impl Store {
    /// Match the source dependency in check_workspace_removal, including
    /// Windows path aliases. A missing binding must not suppress the wake.
    pub fn task_affects_agent_cleanup(&self, attempt: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        let Some((source, checkout)) = db!(self
            .connection
            .query_row(
                "SELECT w.repo_path,w.worktree_path FROM task_attempts c
             JOIN workspaces w ON w.id=c.workspace_id WHERE c.attempt_id=?1",
                [attempt],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            )
            .optional())
        else {
            return Ok(true);
        };
        let mut query = db!(self.connection.prepare_cached(
            "SELECT worktree_path FROM workspaces INDEXED BY workspaces_live_path
             WHERE phase<>'removed' AND agent IS NOT NULL"
        ));
        let paths = db!(query.query_map([], |row| row.get::<_, String>(0)));
        for path in paths {
            let path = db!(path);
            if managed_path_contains(&path, &source) || workspace_paths_overlap(&path, &checkout) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Removal targets the owner, who may have stopped before the checkout's generation started.
    pub fn workspace_removal_eligibility(&self, agent: &str) -> Result<i64> {
        self.ensure_committed_reads()?;
        let id = parse_agent_id(agent)?;
        let preparation = load_workspace(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "managed workspace was not found"))?;
        let owner = load_agent_by_num(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace owner was not found"))?;
        if let Some(command_id) = workspace_removal_fence_tx(&self.connection, id)? {
            return Err(Error::new(
                ErrorCode::PriorCleanupAttempt,
                format!("worktree removal {command_id} already owns this workspace scope"),
            ));
        }
        require_workspace_removable(&self.connection, &owner, &preparation)?;
        Ok(owner.generation)
    }
}

use super::*;

// Admission freezes the checkout separately from the Agent generation.
// Only commands predating that argument use a single generation for both.
pub(super) fn removal_target(cmd: &Command) -> Option<i64> {
    cmd.args
        .get("target_generation")
        .map_or(cmd.generation, Value::as_i64)
}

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

    let marker = workspace.marker();
    let marker_command_id = marker.removal_id();
    if marker.stage == Some("removal") && marker_command_id.is_none() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "workspace removal marker has no exact command ID",
        ));
    }

    let uncertain = marker.failure_may_have_effect();
    if let Some(command_id) = marker_command_id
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
                    || uncertain =>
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
        ) && marker.result["state"] == "failed"
            && !uncertain)
    {
        // A retained marker can prove a refusal after command pruning.
        // Missing or uncertain settlement stays fenced.
        return Ok(Some(command_id.to_owned()));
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
    core::WorkspaceMarker::read(outcome).failure_may_have_effect()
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
        let failure = Self::failed_worktree_removal_on(
            &self.connection,
            parse_agent_id(&workspace.agent)?,
            workspace.target_generation,
            &workspace.start_command_id,
            marker,
        )?;
        Ok(failure.map(|RetainedRemoval::CheckGit(id)| id))
    }

    pub(crate) fn failed_worktree_removal_on(
        conn: &Connection,
        agent: i64,
        generation: i64,
        start: &str,
        marker: &Value,
    ) -> Result<Option<RetainedRemoval>> {
        // Older markers omit the two scope fields. Never ignore a mismatch.
        let receipt = core::WorkspaceMarker::read(marker);
        if receipt.result["state"] != "failed" || !receipt.matches_removal_scope(start, generation)
        {
            return Ok(None);
        }
        let Some(id) = receipt.removal_id() else {
            return Ok(None);
        };
        let Some(record) = load_command_record(conn, id)? else {
            return Ok(None);
        };
        let cmd = record.command;
        let exact = record.target == Some(agent)
            && cmd.verb == "worktree.remove"
            && cmd.state == CommandState::Failed
            && removal_target(&cmd) == Some(generation);
        let uncertain = receipt.failure_may_have_effect()
            || cmd
                .outcome
                .as_ref()
                .is_some_and(worktree_failure_may_have_effect);
        Ok((exact && uncertain).then_some(RetainedRemoval::CheckGit(cmd.id)))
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
    skip_writer_custody: bool,
) -> Result<()> {
    check_workspace_removal(
        connection,
        agent,
        workspace,
        now,
        fresh_refusal,
        skip_writer_custody,
        &mut None,
    )
}

fn check_workspace_removal(
    connection: &Connection,
    agent: &Agent,
    workspace: &WorkspacePreparation,
    now: i64,
    fresh_refusal: bool,
    skip_writer_custody: bool,
    next_check: &mut Option<i64>,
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
    // A missing-directory readback records this refusal on its own receipt
    // instead of failing admission, so the owner sees one record and the
    // next wake re-checks it.
    if !skip_writer_custody {
        require_no_unsettled_workspace_writer(connection, agent)?;
    }
    crate::work_truth::require_workspace_agents_idle(
        connection,
        &workspace.worktree_path,
        Some(parse_agent_id(&agent.id)?),
    )?;
    if !fresh_refusal {
        let until = workspace_quiet_until(connection, agent, workspace)?;
        if until > now {
            *next_check = Some(next_check.map_or(until, |at| at.min(until)));
            return Err(Error::new(
                ErrorCode::Busy,
                "worktree has not been quiet for the required removal period",
            ));
        }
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
pub(crate) const MISSING_WORKTREE_RESUBMIT_MS: i64 = 300_000;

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
    // Intersect the terminal kinds with this Agent's sequence range in
    // the indexes before fetching timestamps, not every turn and tool row.
    connection
        .query_row(
            "SELECT MAX(?3, COALESCE(MAX(ts), ?3)) FROM events WHERE agent=?1 AND generation=?2
             AND seq IN (SELECT seq FROM events
               WHERE kind IN ('session.ended','agent.stopped','agent.failed','agent.lost')
                 AND seq BETWEEN (SELECT MIN(seq) FROM events WHERE agent=?1)
                             AND (SELECT MAX(seq) FROM events WHERE agent=?1))",
            params![agent, generation, updated_at],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

impl Store {
    /// Match the source dependency in check_workspace_removal, including
    /// Windows path aliases. A missing binding must not suppress the wake.
    pub fn task_affects_agent_cleanup(&self, step: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        let Some((source, checkout)) = db!(self
            .connection
            .query_row(
                "SELECT w.repo_path,w.worktree_path FROM integration_steps s
             JOIN task_attempt_custody c ON c.task_id=s.task_id AND c.gen=s.gen
               AND c.attempt_id=json_extract(s.input,'$.scope.attempt_id')
             JOIN workspaces w ON w.id=c.workspace_id
             WHERE s.id=?1 AND s.kind='cleanup'",
                [step],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            )
            .optional())
        else {
            return Ok(true);
        };
        if self.known_artifact_path(&checkout)?.is_some() {
            return Ok(true);
        }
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

    /// The instant a missing-worktree wait ends on a Store clock, if any:
    /// the later of the removal quiet-period end and the missing-directory
    /// resubmission window end. `Ok(None)` means no future Store deadline.
    /// `Err` with `Busy` means a nonterminal borrower overlaps the path,
    /// which raises no event for this Agent. Any other error stays an error.
    pub fn missing_worktree_deadline(&self, agent: &str, now: i64) -> Result<Option<i64>> {
        self.ensure_committed_reads()?;
        let id = parse_agent_id(agent)?;
        let owner: Agent = load_agent_by_num(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace owner disappeared"))?;
        if !owner.is_terminal() {
            return Ok(None);
        }
        let workspace = load_workspace(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace preparation disappeared"))?;
        let quiet_end = workspace_quiet_until(&self.connection, &owner, &workspace)?;
        let window_end: Option<i64> = self
            .connection
            .query_row(
                "SELECT MAX(created_at) FROM commands WHERE target = ?1 AND generation = ?2
                 AND verb = 'worktree.remove' AND json_extract(args, '$.observe_missing') = 1",
                params![id, workspace.target_generation],
                |row| row.get::<_, Option<i64>>(0),
            )
            .map_err(sql_error!())?
            .map(|attempt| attempt.saturating_add(MISSING_WORKTREE_RESUBMIT_MS));
        let end = window_end.map_or(quiet_end, |window| quiet_end.max(window));
        Ok(if end > now { Some(end) } else { None })
    }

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
        self.workspace_removal_check(agent, now, &mut None)
    }

    /// Automatic planning also needs the exact quiet deadline, including borrowers.
    pub fn workspace_removal_check(
        &self,
        agent: &str,
        now: i64,
        next_check: &mut Option<i64>,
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
        check_workspace_removal(
            &self.connection,
            &owner,
            &preparation,
            now,
            false,
            false,
            next_check,
        )?;
        Ok(preparation)
    }
}

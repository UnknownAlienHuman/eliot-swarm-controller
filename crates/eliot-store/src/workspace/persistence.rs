use super::preparation::{finalize_generated_naming, require_workspace_sources_ready};
use super::*;

pub(crate) fn delete_agent_tree_workspaces_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM workspaces WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

/// Transfer the worktree to the successor using the same checkout.
pub(crate) fn transfer_workspace_custody(
    tx: &Transaction<'_>,
    path: &str,
    from: &Agent,
    to: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(workspace) = load_workspace_by_path(tx, path)? else {
        return Ok(()); // Adopted checkout without a Swarm preparation.
    };
    if workspace.agent != from.id || workspace.phase != WorkspacePhase::Ready {
        return Ok(()); // The existing owner stays protected from deletion.
    }
    let from_num = parse_agent_id(&from.id)?;
    let to_num = parse_agent_id(&to.id)?;
    let start: Option<String> = tx
        .query_row(
            "SELECT id FROM commands WHERE target=?1 AND generation=?2
             AND verb IN ('launch','resume') AND state='applied'
             ORDER BY created_at DESC,id DESC LIMIT 1",
            params![to_num, to.generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(start) = start else {
        // A long-lived idle destination can outlast command retention. Its
        // assignment may still transfer, but it has no start receipt to bind.
        return Ok(());
    };
    db!(tx.execute(
        "UPDATE workspaces SET agent=?1,target_generation=?2,start_command_id=?3 WHERE agent=?4",
        params![to_num, to.generation, start, from_num],
    ));
    close_drained_workspace_process_source(tx, from_num, workspace.target_generation, now, events)?;
    Ok(())
}

fn workspace_phase_name(phase: WorkspacePhase) -> &'static str {
    match phase {
        WorkspacePhase::Creating => "creating",
        WorkspacePhase::Ready => "ready",
        WorkspacePhase::Failed => "failed",
        WorkspacePhase::Removing => "removing",
        WorkspacePhase::Removed => "removed",
    }
}

pub(crate) fn persist_workspace(
    tx: &Transaction<'_>,
    old: &WorkspacePreparation,
    next: &WorkspacePreparation,
) -> Result<()> {
    if encode_json(next)?.len() > MAX_PAGE_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "workspace row exceeds readback bound",
        ));
    }
    let changed = tx.execute(
        "UPDATE workspaces SET target_generation=?1, start_command_id=?2, phase=?3, outcome=?4, updated_at=?5
         WHERE agent=?6 AND start_command_id=?7",
        params![next.target_generation, next.start_command_id, workspace_phase_name(next.phase),
            next.outcome.as_ref().map(encode_json).transpose()?, next.updated_at, parse_agent_id(&old.agent)?,
            old.start_command_id],
    ).map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "workspace preparation marker changed",
        ));
    }
    Ok(())
}

pub(crate) fn workspace_event(
    tx: &Transaction<'_>,
    workspace: &WorkspacePreparation,
    now: i64,
) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        &format!("workspace.{}", workspace_phase_name(workspace.phase)),
        "workspace",
        Some(parse_agent_id(&workspace.agent)?),
        Some(workspace.target_generation),
        json!({"start_command_id": workspace.start_command_id, "phase": workspace.phase,
            "target_generation": workspace.target_generation, "outcome": workspace.outcome}),
    )
}

fn last_available_git_observation(
    tx: &Transaction<'_>,
    agent: i64,
    workspace: &WorkspacePreparation,
) -> Result<Value> {
    let observation: Option<(i64, String)> = tx
        .query_row(
            "SELECT ts, data FROM events
             WHERE agent = ?1 AND generation = ?2 AND source = 'git' AND kind = 'git.changed'
               AND json_extract(data, '$.workspace') = ?3
               AND json_extract(data, '$.complete') = 1
             ORDER BY seq DESC LIMIT 1",
            params![agent, workspace.target_generation, workspace.worktree_path],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((observed_at, data)) = observation else {
        return Ok(Value::Null);
    };
    let data: Value = decode_json(&data)?;
    let dirty_path_count = data["dirty"].as_array().map_or(0, Vec::len);
    Ok(json!({
        "observed_at": observed_at,
        "dirty": dirty_path_count > 0,
        "dirty_path_count": dirty_path_count,
        "dirty_digest": data["dirty_digest"],
        "head": data["head"],
    }))
}

pub(super) fn removal_marker(
    tx: &Transaction<'_>,
    agent: i64,
    workspace: &WorkspacePreparation,
    command_id: &str,
    outcome: &WorkspaceRemovalOutcome,
) -> Result<Value> {
    let mut marker = json!({"stage":"removal","command_id":command_id,"result":outcome});
    if matches!(
        outcome,
        WorkspaceRemovalOutcome::Removed {
            directory_absent_before_remove: true,
            ..
        }
    ) {
        marker["last_available_git_observation"] =
            last_available_git_observation(tx, agent, workspace)?;
    }
    Ok(marker)
}

/// Record an owner-verified work commit proof on the Agent workspace
/// outcome. The caller owns the decision receipt and staleness checks.
pub(crate) fn record_work_commit_outcome_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    proof_json: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE workspaces SET outcome = json_set(outcome, '$.work_in_git', json(?3))
         WHERE agent = ?1 AND target_generation = ?2",
        params![agent, generation, proof_json],
    )
    .map_err(sql_error!())?;
    Ok(())
}

/// Both launch authorities reserve the same live path and branch. A removed
/// Task row retains its start and WIP.
pub(crate) fn reserve_workspace(
    tx: &Transaction<'_>,
    owner: core::ExecutionScope,
    start: &str,
    input: &WorkspacePreparationInput,
    phase: WorkspacePhase,
    outcome: Value,
    now: i64,
) -> Result<WorkspacePreparation> {
    let (id, agent) = match &owner {
        core::ExecutionScope::AgentGeneration { agent_id, .. } => {
            let number = parse_agent_id(agent_id)?;
            (format!("agent:{number}"), Some(number))
        }
        core::ExecutionScope::TaskAttempt { attempt_id, .. } => {
            (format!("task:{attempt_id}"), None)
        }
    };
    crate::work_truth::require_workspace_agents_idle(tx, &input.worktree_path, agent)?;
    let mut statement = db!(tx.prepare_cached(
        "SELECT worktree_path, repo_common_dir=?1 AND requested_branch=?2
         FROM workspaces WHERE phase<>'removed'"
    ));
    let mut rows = db!(statement.query(params![input.repo_common_dir, input.requested_branch]));
    while let Some(row) = db!(rows.next()) {
        if workspace_paths_overlap(&input.worktree_path, &db!(row.get::<_, String>(0))) {
            return Err(Error::new(
                ErrorCode::Busy,
                "Workspace overlaps a retained worktree",
            ));
        }
        if db!(row.get::<_, bool>(1)) {
            return Err(Error::new(
                ErrorCode::AlreadyExists,
                "workspace branch is already reserved by a managed worktree in this repository",
            ));
        }
    }
    let mut workspace = input.clone().bind(owner, start, phase, now);
    workspace.outcome = Some(outcome);
    if encode_json(&workspace)?.len() > MAX_PAGE_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "workspace row exceeds readback bound",
        ));
    }
    db!(tx.execute(
        "INSERT INTO workspaces(id,agent,target_generation,start_command_id,project,repo_path,repo_common_dir,
             requested_branch,base_ref,base_oid,worktree_path,frozen_setup,phase,outcome,updated_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
        params![id,agent,workspace.target_generation,agent.map(|_| start),input.project,input.repo_path,input.repo_common_dir,
            input.requested_branch,input.base_ref,input.base_oid,input.worktree_path,encode_json(&input.frozen_setup)?,
            workspace_phase_name(phase),encode_json(&workspace.outcome)?,now],
    ));
    Ok(workspace)
}

/// The Attempt owner authorizes the transition in the same transaction.
/// Match its exact reference even for a cleanup of an older generation.
pub(crate) fn workspace_mutator(
    tx: &Transaction<'_>,
    scope: &core::CommandScope,
    prior: Option<&core::ProcessIdentity>,
    next: Option<&core::ProcessIdentity>,
    now: i64,
) -> Result<()> {
    require_workspace_change(tx.execute(
        "UPDATE workspaces SET process_json=?4,updated_at=?5
         WHERE id=(SELECT workspace_id FROM task_attempts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3)
           AND phase IN ('creating','ready') AND process_json IS ?6",
        params![scope.task,scope.r#gen,scope.attempt_id,next.map(encode_json).transpose()?,now,
            prior.map(encode_json).transpose()?],
    ))
}

pub(crate) fn settle_task_creation(
    tx: &Transaction<'_>,
    scope: &core::CommandScope,
    present: bool,
    now: i64,
) -> Result<()> {
    require_workspace_change(tx.execute(
        "UPDATE workspaces SET phase=?4,updated_at=?5,process_json=NULL
         WHERE id=(SELECT workspace_id FROM task_attempts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3)
           AND phase IN ('creating','ready')",
        params![scope.task,scope.r#gen,scope.attempt_id,if present {"ready"} else {"removed"},now],
    ))
}

pub(crate) fn settle_task_cleanup_workspace_tx(
    tx: &Transaction<'_>,
    scope: &core::CommandScope,
    now: i64,
) -> Result<()> {
    require_workspace_change(tx.execute(
        "UPDATE workspaces SET phase='removed',updated_at=?4
         WHERE id=(SELECT workspace_id FROM task_attempts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3)
           AND phase IN ('ready','removed')",
        params![scope.task,scope.r#gen,scope.attempt_id,now],
    ))
}

fn require_workspace_change(result: rusqlite::Result<usize>) -> Result<()> {
    if db!(result) != 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Workspace custody changed",
        ));
    }
    Ok(())
}

pub(crate) fn admit_workspace_preparation(
    tx: &Transaction<'_>,
    request: &SubmitCommand,
    input: Option<&WorkspacePreparationInput>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let command = load_command_record(tx, &request.id)?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "start command disappeared"))?;
    let agent_num = command
        .target
        .ok_or_else(|| Error::new(ErrorCode::Internal, "start has no Agent"))?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "start Agent disappeared"))?;
    let target = agent
        .generation
        .checked_add(1)
        .ok_or_else(|| Error::new(ErrorCode::BadState, "generation overflow"))?;
    if request.verb == "launch" {
        let Some(input) = input else {
            return Ok(());
        };
        require_workspace_sources_ready(tx, &input.repo_path, &input.frozen_setup)?;
        // A generated standard is finalized here, where the admitted Agent
        // ID is known. Uniqueness comes from that ID, never from caller
        // command-id syntax; an explicitly requested branch always wins.
        let (requested_branch, worktree_path) = match input.generated.as_ref() {
            Some(naming) => finalize_generated_naming(tx, input, &agent.id, naming)?,
            None => (input.requested_branch.clone(), input.worktree_path.clone()),
        };
        let input = WorkspacePreparationInput {
            requested_branch,
            worktree_path,
            ..input.clone()
        };
        let workspace = reserve_workspace(
            tx,
            core::ExecutionScope::AgentGeneration {
                agent_id: agent.id,
                generation: target,
            },
            &request.id,
            &input,
            WorkspacePhase::Creating,
            json!({}),
            now,
        )?;
        if input.generated.is_some() {
            // The admitted Agent row still carries the frozen placeholder;
            // rebind it to the finalized standard worktree so the dispatch
            // gate and `swarm show` readback agree with the workspace row.
            db!(assign_worktree_path(
                tx,
                &workspace.worktree_path,
                agent_num
            ));
        }
        events.push(workspace_event(tx, &workspace, now)?);
    } else if let Some(mut workspace) = load_workspace(tx, agent_num)? {
        if !matches!(
            workspace.phase,
            WorkspacePhase::Ready | WorkspacePhase::Removed
        ) || workspace_cancel_requested(&workspace)
            || workspace.target_generation != agent.generation
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "resume requires a previously ready retained worktree",
            ));
        }
        if let Some(input) = input {
            let retained: WorkspacePreparationInput = serde_json::from_value(json!(&workspace))
                .map_err(|_| Error::new(ErrorCode::Internal, "invalid retained workspace"))?;
            if *input != retained {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "resume cannot replace frozen workspace inputs",
                ));
            }
        }
        require_managed_path_ready(tx, &workspace.repo_path, None)?;
        let old = workspace.clone();
        workspace.start_command_id = request.id.clone();
        workspace.target_generation = target;
        workspace.phase = WorkspacePhase::Creating;
        workspace.outcome = Some(json!({"reuse":true, "resume_previous":{
            "start_command_id":old.start_command_id, "phase":old.phase
        }}));
        workspace.updated_at = now;
        persist_workspace(tx, &old, &workspace)?;
        events.push(workspace_event(tx, &workspace, now)?);
        close_finished_workspace_process_source(tx, agent_num, old.target_generation, now, events)?;
    } else if input.is_some() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "resume does not create a replacement for an unmanaged workspace",
        ));
    }
    Ok(())
}

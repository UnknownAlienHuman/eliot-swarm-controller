use super::preparation::{finalize_generated_naming, require_workspace_sources_ready};
use super::*;

pub(crate) fn delete_agent_tree_workspaces_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM workspaces WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

/// Rebind the operational receipt and Git artifacts to the successor's exact
/// generation. Preserve the first preparation identity and all Git/setup facts.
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
    let original = json!({"agent": workspace.agent, "generation": workspace.target_generation,
        "start_command_id": workspace.start_command_id});
    db!(tx.execute(
        "UPDATE workspaces SET agent=?1,target_generation=?2,start_command_id=?3,
         original_preparation=COALESCE(original_preparation,?4) WHERE agent=?5",
        params![
            to_num,
            to.generation,
            start,
            encode_json(&original)?,
            from_num
        ],
    ));
    let ancestry = encode_json(&json!([format!("{}:{}", to.id, to.generation)]))?;
    db!(cleanup::transfer_workspace_artifacts_tx(
        tx,
        cleanup::WorkspaceArtifactTransfer {
            successor_agent: to_num,
            successor_generation: to.generation,
            successor_id: &to.id,
            ancestry_json: &ancestry,
            predecessor_agent: from_num,
            path,
        },
    ));
    close_drained_workspace_process_source(tx, from_num, workspace.target_generation, now, events)?;
    Ok(())
}

fn workspace_phase_name(phase: WorkspacePhase) -> &'static str {
    match phase {
        WorkspacePhase::Creating => "creating",
        WorkspacePhase::SetupReady => "setup_ready",
        WorkspacePhase::SetupRunning => "setup_running",
        WorkspacePhase::Ready => "ready",
        WorkspacePhase::Unknown => "unknown",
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
        "UPDATE workspaces SET target_generation = ?1, start_command_id = ?2, phase = ?3, setup_index = ?4, outcome = ?5, updated_at = ?6
         WHERE agent = ?7 AND start_command_id = ?8 AND target_generation = ?9 AND phase = ?10 AND setup_index = ?11 AND outcome IS ?12",
        params![next.target_generation, next.start_command_id, workspace_phase_name(next.phase), next.setup_index as i64,
            next.outcome.as_ref().map(encode_json).transpose()?, next.updated_at, parse_agent_id(&old.agent)?,
            old.start_command_id, old.target_generation, workspace_phase_name(old.phase), old.setup_index as i64,
            old.outcome.as_ref().map(encode_json).transpose()?],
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
    let mut outcome = workspace.outcome.clone();
    if let Some(outcome) = outcome.as_mut().and_then(Value::as_object_mut) {
        outcome.remove("removal_write_guard");
    }
    insert_daemon_event(
        tx,
        now,
        &format!("workspace.{}", workspace_phase_name(workspace.phase)),
        "workspace",
        Some(parse_agent_id(&workspace.agent)?),
        Some(workspace.target_generation),
        json!({"start_command_id": workspace.start_command_id, "phase": workspace.phase,
            "setup_index": workspace.setup_index, "target_generation": workspace.target_generation, "outcome": outcome}),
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
    let previous = workspace.outcome.as_ref();
    let mut marker = json!({
        "stage": "removal", "command_id": command_id, "result": outcome,
        "previous_phase": previous.and_then(|value| value.get("previous_phase"))
    });
    if matches!(outcome, WorkspaceRemovalOutcome::Unknown { code, .. }
        if code == "workspace_git_drain_unknown")
    {
        marker["result"]["where"] = json!("workspace.remove.git_drain");
        marker["result"]["origin"] = json!(core::FailureOrigin::Swarm);
    }
    if let Some(tip) = previous.and_then(|value| value.get("branch_tip_before_remove")) {
        marker["branch_tip_before_remove"] = tip.clone();
    }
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
    preserve_native_git_write_marker(previous, &mut marker);
    preserve_worktree_creation_identity(previous, &mut marker);
    preserve_workspace_stop_id(previous, &mut marker);
    Ok(marker)
}

pub(super) fn apply_removed_workspace(
    tx: &Transaction<'_>,
    workspace: &mut WorkspacePreparation,
    outcome: &WorkspaceRemovalOutcome,
) -> Result<()> {
    let WorkspaceRemovalOutcome::Removed {
        repo_common_dir,
        worktree_path,
        branch,
        branch_retained,
        directory_absent_before_remove,
        branch_absent_before_remove,
    } = outcome
    else {
        return Err(Error::new(
            ErrorCode::BadState,
            "workspace removal has no definite readback",
        ));
    };
    let absent_before_remove = !branch_retained
        && *directory_absent_before_remove
        && *branch_absent_before_remove
        && workspace
            .outcome
            .as_ref()
            .is_some_and(|marker| marker["native_git_write_dispatched"].as_bool() == Some(false));
    if repo_common_dir != &workspace.repo_common_dir
        || worktree_path != &workspace.worktree_path
        || branch != &workspace.requested_branch
        || !(*branch_retained && !branch_absent_before_remove || absent_before_remove)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "removal readback must prove exact absence and either retain the branch or prove its prior absence without a Git write",
        ));
    }
    workspace.phase = WorkspacePhase::Removed;
    db!(agent_edits::delete_workspace_edits_tx(
        tx,
        &workspace.worktree_path
    ));
    Ok(())
}

impl Store {
    pub fn is_legacy_missing_branch_removal(outcome: &Value, command_id: &str) -> bool {
        outcome["stage"] == "removal"
            && outcome["command_id"].as_str() == Some(command_id)
            && outcome["native_git_write_dispatched"].as_bool() == Some(false)
            && outcome.get("removal_write_guard").is_none()
            && outcome["result"]["state"] == "unknown"
            && outcome["result"]["code"] == "source_integrity"
            && outcome["result"]["message"] == "removed workspace branch was not retained"
    }
}

pub(crate) fn resolve_legacy_removal_tx(
    tx: &Transaction<'_>,
    command: &CommandRecord,
    proof: &WorkspacePreparation,
    outcome: &WorkspaceRemovalOutcome,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Value> {
    let agent_num = parse_agent_id(&proof.agent)?;
    let id = &command.command.id;
    let eligible = |marker: &Value| Store::is_legacy_missing_branch_removal(marker, id);
    if command.target != Some(agent_num)
        || command.command.generation != Some(proof.target_generation)
        || proof.phase != WorkspacePhase::Unknown
        || !command.command.outcome.as_ref().is_some_and(eligible)
        || !proof.outcome.as_ref().is_some_and(eligible)
        || !matches!(
            outcome,
            WorkspaceRemovalOutcome::Removed {
                branch_retained: false,
                directory_absent_before_remove: true,
                branch_absent_before_remove: true,
                ..
            }
        )
        || load_workspace(tx, agent_num)?.as_ref() != Some(proof)
        || !load_agent_by_num(tx, agent_num)?.is_some_and(|agent| {
            agent.generation == proof.target_generation
                && agent.is_terminal()
                && agent.active_turn.is_none()
        })
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "legacy removal no longer matches its exact no-write absence readback",
        ));
    }
    let marker = removal_marker(tx, agent_num, proof, id, outcome)?;
    let mut workspace = proof.clone();
    apply_removed_workspace(tx, &mut workspace, outcome)?;
    workspace.outcome = Some(marker.clone());
    workspace.updated_at = now;
    persist_workspace(tx, proof, &workspace)?;
    events.push(workspace_event(tx, &workspace, now)?);
    close_finished_workspace_process_source(tx, agent_num, proof.target_generation, now, events)?;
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

pub(crate) fn reconcile_no_write_removal_tx(
    tx: &Transaction<'_>,
    proof: &WorkspacePreparation,
    id: &str,
    readback: crate::RemovalEvidence,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<(CommandRecord, CommandState, Value)>> {
    let agent_num = parse_agent_id(&proof.agent)?;
    let Some(record) = load_command_record(tx, id)? else {
        return Ok(None);
    };
    let eligible = |marker: &Value| Store::is_no_write_unknown_removal(marker, id);
    if record.state != CommandState::Unknown
        || record.command.verb != "worktree.remove"
        || record.command.method != "command.submit"
        || record.target != Some(agent_num)
        || record.command.generation != Some(proof.target_generation)
        || proof.phase != WorkspacePhase::Unknown
        || !proof.outcome.as_ref().is_some_and(eligible)
        || !record.command.outcome.as_ref().is_some_and(eligible)
        || load_workspace(tx, agent_num)?.as_ref() != Some(proof)
        || !load_agent_by_num(tx, agent_num)?.is_some_and(|agent| {
            agent.generation == proof.target_generation
                && agent.is_terminal()
                && !agent.observe_only
                && agent.active_turn.is_none()
        })
        || workspace_has_borrowers(tx, Some(&proof.agent), &proof.worktree_path)?
        || repo_git_write_conflicts_tx(tx, id, &proof.repo_common_dir)?
    {
        return Ok(None);
    }
    let mut workspace = proof.clone();
    let (state, outcome) = match readback {
        crate::RemovalEvidence::Present => {
            let previous = proof
                .outcome
                .as_ref()
                .and_then(|marker| marker["previous_phase"].as_str());
            workspace.phase = match previous {
                Some("ready") => WorkspacePhase::Ready,
                Some("failed") => WorkspacePhase::Failed,
                _ => return Ok(None),
            };
            (
                CommandState::Failed,
                WorkspaceRemovalOutcome::Failed {
                    code: "workspace_git_not_dispatched".to_owned(),
                    message: "The checkout is present and no removal write was dispatched."
                        .to_owned(),
                    failure_where: Some("workspace.remove.readback".to_owned()),
                },
            )
        }
        crate::RemovalEvidence::Absent(
            outcome @ WorkspaceRemovalOutcome::Removed {
                directory_absent_before_remove: true,
                ..
            },
        ) => {
            apply_removed_workspace(tx, &mut workspace, &outcome)?;
            (CommandState::Applied, outcome)
        }
        crate::RemovalEvidence::Absent(_) => return Ok(None),
    };
    let marker = removal_marker(tx, agent_num, proof, id, &outcome)?;
    workspace.outcome = Some(marker.clone());
    workspace.updated_at = now;
    persist_workspace(tx, proof, &workspace)?;
    events.push(workspace_event(tx, &workspace, now)?);
    close_finished_workspace_process_source(tx, agent_num, proof.target_generation, now, events)?;
    Ok(Some((record, state, marker)))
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
        require_workspace_sources_ready(tx, &input.repo_path, &input.frozen_setup, 0)?;
        // A generated standard is finalized here, where the admitted Agent
        // ID is known. Uniqueness comes from that ID, never from caller
        // command-id syntax; an explicitly requested branch always wins.
        let (requested_branch, worktree_path) = match input.generated.as_ref() {
            Some(naming) => finalize_generated_naming(tx, input, &agent.id, naming)?,
            None => (input.requested_branch.clone(), input.worktree_path.clone()),
        };
        cleanup::require_workspace_unreserved(tx, &worktree_path, Some(&input.repo_common_dir))?;
        let branch_reserved = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM workspaces
             WHERE repo_common_dir = ?1 AND requested_branch = ?2 AND phase <> 'removed')",
                params![input.repo_common_dir, requested_branch],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?;
        if branch_reserved {
            return Err(Error::new(
                ErrorCode::AlreadyExists,
                "workspace branch is already reserved by a managed worktree in this repository",
            ));
        }
        let workspace = WorkspacePreparation {
            agent: agent.id,
            target_generation: target,
            start_command_id: request.id.clone(),
            project: input.project.clone(),
            repo_path: input.repo_path.clone(),
            repo_common_dir: input.repo_common_dir.clone(),
            requested_branch,
            base_ref: input.base_ref.clone(),
            base_oid: input.base_oid.clone(),
            worktree_path,
            frozen_setup: input.frozen_setup.clone(),
            phase: WorkspacePhase::Creating,
            setup_index: 0,
            outcome: Some(json!({
                "stage": "creation",
                "reuse": false,
                "native_git_write_dispatched": false,
            })),
            updated_at: now,
        };
        if encode_json(&workspace)?.len() > MAX_PAGE_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "workspace row exceeds readback bound",
            ));
        }
        db!(tx.execute(
            "INSERT INTO workspaces(agent,target_generation,start_command_id,project,repo_path,repo_common_dir,requested_branch,base_ref,base_oid,
             worktree_path,frozen_setup,phase,setup_index,outcome,updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'creating',0,?12,?13)",
            params![agent_num, target, workspace.start_command_id, workspace.project, workspace.repo_path, workspace.repo_common_dir,
                workspace.requested_branch, workspace.base_ref, workspace.base_oid, workspace.worktree_path, encode_json(&workspace.frozen_setup)?,
                workspace.outcome.as_ref().map(encode_json).transpose()?, now],
        ));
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
        cleanup::require_workspace_unreserved(
            tx,
            &workspace.worktree_path,
            Some(&workspace.repo_common_dir),
        )?;
        if workspace.phase != WorkspacePhase::Ready
            || workspace_cancel_requested(&workspace)
            || workspace.target_generation != agent.generation
            || workspace.setup_index != workspace.frozen_setup.len()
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
        require_workspace_sources_ready(
            tx,
            &workspace.repo_path,
            &workspace.frozen_setup,
            workspace.setup_index,
        )?;
        let old = workspace.clone();
        crate::coordination::sync_owner_wait_tx(
            tx,
            &format!("workspace-resume:{}", agent.id),
            None,
            now,
        )?;
        let mut previous_outcome = old.outcome.clone().unwrap_or(Value::Null);
        if let Some(outcome) = previous_outcome.as_object_mut() {
            outcome.remove("resume_previous");
        }
        let resume_previous = json!({
            "start_command_id": old.start_command_id.as_str(),
            "target_generation": old.target_generation,
            "outcome": previous_outcome,
        });
        workspace.start_command_id = request.id.clone();
        workspace.target_generation = target;
        workspace.phase = WorkspacePhase::Creating;
        let mut outcome = json!({
            "stage": "creation",
            "reuse": true,
            "native_git_write_dispatched": false,
            "resume_previous": resume_previous,
        });
        preserve_worktree_creation_identity(old.outcome.as_ref(), &mut outcome);
        workspace.outcome = Some(outcome);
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

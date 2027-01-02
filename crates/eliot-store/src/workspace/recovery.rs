use super::preparation::preparation_command;
use super::*;

pub(super) fn settle_workspace_cancel_tx(
    tx: &Transaction<'_>,
    old: &WorkspacePreparation,
    stop_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<WorkspacePreparation> {
    let (start, agent) = preparation_command(tx, old)?;
    let agent_num = parse_agent_id(&agent.id)?;
    let stop = load_command_record(tx, stop_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "stop command was not found"))?;
    if old.stop_command_id() != Some(stop_id)
        || stop.command.verb != "stop"
        || stop.target != Some(agent_num)
        || stop.command.generation != Some(agent.generation)
        || stop.expected_turn_id.is_some()
        || !matches!(
            stop.state,
            CommandState::Dispatched | CommandState::Interrupted | CommandState::Applied
        )
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "cancellation is not bound to its dispatched stop command",
        ));
    }

    let pending_start = matches!(start.state, CommandState::Accepted | CommandState::Queued);
    if !pending_start {
        return Err(Error::new(
            ErrorCode::BadState,
            "workspace cancellation start is already settled",
        ));
    }

    let mut workspace = old.clone();
    workspace.phase = WorkspacePhase::Failed;
    workspace.outcome = Some(json!({"stage":"cancel","stop_command_id":stop_id}));
    workspace.updated_at = now;
    let restored_workspace =
        settle_preparation_command(tx, &workspace, CommandState::Cancelled, now, events)?;

    // Startup can independently settle the old Agent's Stop from its process
    // exit proof. Finish the workspace cancellation without a second receipt.
    if stop.state != CommandState::Applied {
        let stop_state = CommandState::Applied;
        let stop_outcome = json!({"stage": "workspace_cancel", "start_command_id": old.start_command_id,
            "target_generation": old.target_generation, "detail": workspace.outcome});
        write_command_state(tx, stop_id, stop_state, Some(&stop_outcome), None, now)?;
        events.push(insert_daemon_command_event(
            tx,
            now,
            &format!("command.{}", stop_state.as_str()),
            Some(agent_num),
            start.command.generation,
            stop_id,
            json!({"command_id": stop_id, "outcome": stop_outcome}),
        )?);
    }

    if let Some(restored) = restored_workspace {
        return Ok(restored);
    }
    persist_workspace(tx, old, &workspace)?;
    events.push(workspace_event(tx, &workspace, now)?);
    Ok(workspace)
}

pub(crate) fn pending_workspace_for_stop(
    connection: &Connection,
    agent: &Agent,
) -> Result<Option<WorkspacePreparation>> {
    let Some(workspace) = load_workspace(connection, parse_agent_id(&agent.id)?)? else {
        return Ok(None);
    };
    if agent.generation.checked_add(1) != Some(workspace.target_generation)
        || matches!(
            workspace.phase,
            WorkspacePhase::Removing | WorkspacePhase::Removed | WorkspacePhase::Failed
        )
    {
        return Ok(None);
    }
    let start = load_command_record(connection, &workspace.start_command_id)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "workspace start disappeared"))?;
    Ok(matches!(start.state, CommandState::Accepted | CommandState::Queued).then_some(workspace))
}

pub(super) fn request_workspace_cancel_tx(
    tx: &Transaction<'_>,
    workspace: &mut WorkspacePreparation,
    stop_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if workspace.stop_command_id().is_some() {
        return Err(Error::new(
            ErrorCode::Busy,
            "Workspace cancellation already requested",
        ));
    }
    let (start, agent) = preparation_command(tx, workspace)?;
    let stop = load_command_record(tx, stop_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "stop command was not found"))?;
    project_assignment::check_dispatch(tx, &stop)?;
    projects::validate_project_command_dispatch_tx(tx, &stop)?;
    if stop.command.verb != "stop"
        || stop.target != start.target
        || stop.command.generation != Some(agent.generation)
        || stop.expected_turn_id.is_some()
        || !matches!(start.state, CommandState::Accepted | CommandState::Queued)
        || !matches!(stop.state, CommandState::Accepted | CommandState::Queued)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "preparation cancellation requires its exact undispatched stop",
        ));
    }
    let old = workspace.clone();
    let outcome = workspace.outcome.get_or_insert_with(|| json!({}));
    outcome["cancel_requested"] = json!(true);
    outcome["stop_command_id"] = json!(stop_id);
    workspace.updated_at = now;
    persist_workspace(tx, &old, workspace)?;
    let result = json!({"stage": "workspace_cancel", "start_command_id": workspace.start_command_id, "target_generation": workspace.target_generation});
    update_command_state(
        tx,
        stop_id,
        CommandState::Dispatched,
        Some(&result),
        None,
        now,
    )?;
    events.push(workspace_event(tx, workspace, now)?);
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.dispatched",
        start.target,
        Some(agent.generation),
        stop_id,
        json!({"command_id": stop_id, "verb": "stop", "outcome": result}),
    )?);
    Ok(())
}

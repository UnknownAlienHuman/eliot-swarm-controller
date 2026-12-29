use super::preparation::preparation_command;
use super::queries::{WORKSPACE_COLUMNS, workspace_from_row};
use super::*;
use crate::lifecycle::cancel_unstarted_resume_input_tx;

fn owner_resolved_failure(command: &CommandRecord) -> bool {
    command.state == CommandState::Failed
        && command
            .command
            .outcome
            .as_ref()
            .and_then(|outcome| outcome.get("resolution_source"))
            .and_then(Value::as_str)
            == Some("owner")
}

fn no_git_write_creation_cancel(workspace: &WorkspacePreparation) -> bool {
    let marker = workspace.marker();
    marker.no_write_creation() && marker.cancel_requested == Some(true)
}

fn can_settle_workspace_stop(
    workspace: &WorkspacePreparation,
    stop: &CommandRecord,
    stopped: bool,
) -> bool {
    matches!(stop.state, CommandState::Dispatched | CommandState::Unknown)
        || (stop.state == CommandState::Applied
            && stopped
            && workspace.phase == WorkspacePhase::Unknown
            && no_git_write_creation_cancel(workspace))
}

pub(super) fn settle_workspace_cancel_tx(
    tx: &Transaction<'_>,
    old: &WorkspacePreparation,
    start: &Command,
    stop_id: &str,
    outcome: &WorkspaceCancelOutcome,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<WorkspacePreparation> {
    let previous = old.marker();
    // Keep creation's repository write fence while its effects are uncertain.
    let stage = if matches!(outcome, WorkspaceCancelOutcome::Unknown { .. })
        && previous.stage == Some("creation")
    {
        "creation"
    } else {
        "cancel"
    };
    let marker = super::persistence::preparation_marker(
        previous,
        old.outcome.as_ref(),
        json!({"stage": stage, "reuse": start.verb == "resume", "stop_command_id": stop_id,
            "cancel_requested": true, "result": outcome}),
    );
    if old.outcome.as_ref() == Some(&marker) {
        return Ok(old.clone());
    }
    let (start, agent) = preparation_command(tx, old)?;
    if encode_json(&marker)?.len() > MAX_EVENT_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "workspace outcome exceeds its bound",
        ));
    }
    let agent_num = parse_agent_id(&agent.id)?;
    let stop = load_command_record(tx, stop_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "stop command was not found"))?;
    let stopped = matches!(outcome, WorkspaceCancelOutcome::Stopped);
    if previous.cancel_requested != Some(true)
        || previous.stop_command_id != Some(stop_id)
        || stop.command.verb != "stop"
        || stop.target != Some(agent_num)
        || stop.command.generation != Some(agent.generation)
        || stop.expected_turn_id.is_some()
        || !can_settle_workspace_stop(old, &stop, stopped)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "cancellation is not bound to its dispatched stop command",
        ));
    }

    let pending_start = matches!(
        start.state,
        CommandState::Accepted | CommandState::Queued | CommandState::Unknown
    );
    let owner_resolved_resume = stopped
        && old.phase == WorkspacePhase::Unknown
        && no_git_write_creation_cancel(old)
        && start.command.verb == "resume"
        && owner_resolved_failure(&start);
    if !pending_start && !owner_resolved_resume {
        return Err(Error::new(
            ErrorCode::BadState,
            "workspace cancellation start is already settled",
        ));
    }

    let mut workspace = old.clone();
    workspace.phase = if stopped {
        WorkspacePhase::Failed
    } else {
        WorkspacePhase::Unknown
    };
    workspace.outcome = Some(marker);
    workspace.updated_at = now;
    let result_state = if stopped {
        CommandState::Cancelled
    } else {
        CommandState::Unknown
    };
    let restored_workspace = if pending_start {
        settle_preparation_command(tx, &workspace, result_state, now, events)?
    } else {
        Some(
            cancel_unstarted_resume_input_tx(
                tx,
                agent_num,
                &start.command.id,
                "workspace_stop_confirmed",
                now,
                events,
                true,
            )?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "owner-resolved resume cancellation lost its retained workspace",
                )
            })?,
        )
    };

    // Startup can independently settle the old Agent's Stop from its process
    // exit proof. Finish the workspace cancellation without a second receipt.
    if stop.state != CommandState::Applied {
        let stop_state = if stopped {
            CommandState::Applied
        } else {
            CommandState::Unknown
        };
        let stop_outcome = json!({"stage": "workspace_cancel", "start_command_id": old.start_command_id,
            "target_generation": old.target_generation, "detail": workspace.outcome});
        update_command_state(tx, stop_id, stop_state, Some(&stop_outcome), None, now)?;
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

impl Store {
    /// This generation only reserved a read-only check of its retained checkout.
    pub fn resume_workspace_preflight_unperformed(workspace: &WorkspacePreparation) -> bool {
        let marker = workspace.marker();
        matches!(
            workspace.phase,
            WorkspacePhase::Creating | WorkspacePhase::Unknown
        ) && marker.no_write_creation()
            && marker.cancel_requested != Some(true)
            && workspace.setup_index == workspace.frozen_setup.len()
            && marker.reuse == Some(true)
            && marker.resume_previous.is_some_and(Value::is_object)
    }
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
    Ok(matches!(
        start.state,
        CommandState::Accepted | CommandState::Queued | CommandState::Unknown
    )
    .then_some(workspace))
}

pub(super) fn request_workspace_cancel_tx(
    tx: &Transaction<'_>,
    workspace: &mut WorkspacePreparation,
    stop_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let marker = workspace.marker();
    if matches!(
        workspace.phase,
        WorkspacePhase::Failed | WorkspacePhase::Removing | WorkspacePhase::Removed
    ) || marker.stage == Some("removal")
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "workspace cancellation cannot replace removal or terminal preparation",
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
        || !matches!(
            start.state,
            CommandState::Accepted | CommandState::Queued | CommandState::Unknown
        )
        || !matches!(stop.state, CommandState::Accepted | CommandState::Queued)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "preparation cancellation requires its exact undispatched stop",
        ));
    }
    if marker.cancel_requested == Some(true) {
        let message = marker.stop_command_id.map_or_else(
            || {
                "A Stop already requested workspace cancellation. Read back the workspace state."
                    .to_owned()
            },
            |id| {
                format!(
                    "Stop {id} already requested workspace cancellation. Read back that command."
                )
            },
        );
        return Err(Error::new(ErrorCode::Unknown, message)
            .with_where("store.dispatch.workspace_cancel")
            .with_origin(
                core::FailureOrigin::Swarm,
                "workspace cancellation was already committed",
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

/// The Owner can refuse an unwritten removal, not clear an uncertain Git write.
/// Older releases recorded the same decision on the command alone.
pub(crate) fn resolve_failed_removal_tx(
    tx: &Transaction<'_>,
    record: &CommandRecord,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<Value>> {
    let command = &record.command;
    let Some(agent) = record.target else {
        return Ok(None);
    };
    let Some(old) = load_workspace(tx, agent)? else {
        return Ok(None);
    };
    let marker = old.marker();
    let Some(phase) = unwritten_removal_phase(marker, &command.id) else {
        return Ok(None);
    };
    if command.verb != "worktree.remove"
        || old.phase != WorkspacePhase::Unknown
        || !marker.matches_removal_scope(&old.start_command_id, old.target_generation)
        || record.state == CommandState::Unknown && command.outcome != old.outcome
        || removal_target(command) != Some(old.target_generation)
        || !load_agent_by_num(tx, agent)?.is_some_and(|owner| {
            command.generation == Some(owner.generation)
                && owner.is_terminal()
                && owner.active_turn.is_none()
        })
    {
        return Ok(None);
    }
    let mut next = old.clone();
    next.phase = phase;
    next.updated_at = now;
    next.outcome = Some(super::persistence::removal_marker(
        tx,
        agent,
        &old,
        &command.id,
        &WorkspaceRemovalOutcome::Failed {
            code: "workspace_git_not_dispatched".to_owned(),
            message: "Git worktree removal was never dispatched.".to_owned(),
            failure_where: Some("workspace.remove.readback".to_owned()),
        },
    )?);
    persist_workspace(tx, &old, &next)?;
    events.push(workspace_event(tx, &next, now)?);
    Ok(next.outcome)
}

pub(crate) fn recover_workspaces(
    tx: &Transaction<'_>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let mut statement = tx.prepare(&format!(
        "SELECT {WORKSPACE_COLUMNS} FROM workspaces WHERE agent IS NOT NULL AND (phase IN ('creating','setup_running','removing')
         OR (phase IN ('setup_ready','ready') AND
             CASE WHEN json_valid(outcome) THEN json_extract(outcome, '$.cancel_requested') = 1 END)
         OR (phase = 'unknown' AND CASE WHEN json_valid(outcome) THEN
             (json_extract(outcome, '$.reuse') = 1 OR json_extract(outcome, '$.stage') = 'removal')
             AND json_extract(outcome, '$.native_git_write_dispatched') = 0 END))"
    )).map_err(sql_error!())?;
    let rows = statement
        .query_map([], workspace_from_row)
        .map_err(sql_error!())?;
    let workspaces = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    drop(statement);
    for mut workspace in workspaces {
        if workspace.phase == WorkspacePhase::Unknown
            && let Some(id) = workspace.marker().removal_id()
        {
            if let Some(record) = load_command_record(tx, id)?
                && owner_resolved_failure(&record)
                && record.target == Some(parse_agent_id(&workspace.agent)?)
            {
                resolve_failed_removal_tx(tx, &record, now, events)?;
            }
            continue;
        }
        let old = workspace.clone();
        if Store::resume_workspace_preflight_unperformed(&workspace) {
            let (start, _) = match preparation_command(tx, &workspace) {
                Ok(binding) => binding,
                Err(error)
                    if workspace.phase == WorkspacePhase::Unknown
                        && matches!(
                            error.code,
                            ErrorCode::NotFound | ErrorCode::StaleGeneration
                        ) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            if start.command.verb == "resume"
                && matches!(start.state, CommandState::Accepted | CommandState::Unknown)
            {
                // This resume has never dispatched a Git or native write.
                // Re-enter the ordinary read-only preflight, including its
                // definitive rejection if the checkout no longer verifies.
                if start.state == CommandState::Unknown {
                    write_command_state(
                        tx,
                        &start.command.id,
                        CommandState::Accepted,
                        None,
                        None,
                        now,
                    )?;
                    events.push(insert_daemon_command_event(
                        tx,
                        now,
                        "command.accepted",
                        start.target,
                        start.command.generation,
                        &start.command.id,
                        json!({"command_id": start.command.id, "reason": "workspace_resume_preflight"}),
                    )?);
                }
                if workspace.phase == WorkspacePhase::Unknown {
                    workspace.phase = WorkspacePhase::Creating;
                    workspace.updated_at = now;
                    persist_workspace(tx, &old, &workspace)?;
                    events.push(workspace_event(tx, &workspace, now)?);
                }
                continue;
            }
        }
        if workspace.phase == WorkspacePhase::Unknown {
            continue;
        }
        let removing = workspace.phase == WorkspacePhase::Removing;
        workspace.phase = WorkspacePhase::Unknown;
        let outcome = workspace.outcome.get_or_insert_with(|| json!({}));
        outcome["reason"] = json!("daemon_restart");
        workspace.updated_at = now;
        if !removing {
            let _ = settle_preparation_command(tx, &workspace, CommandState::Unknown, now, events)?;
        }
        persist_workspace(tx, &old, &workspace)?;
        events.push(workspace_event(tx, &workspace, now)?);
    }
    Ok(())
}

pub(crate) fn recover_workspace_cancellations(
    tx: &Transaction<'_>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let mut statement = tx
        .prepare(&format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspaces
             WHERE agent IS NOT NULL AND phase = 'unknown' AND CASE WHEN json_valid(outcome) THEN
                 json_extract(outcome, '$.stage') = 'creation'
                 AND json_extract(outcome, '$.cancel_requested') = 1
                 AND json_extract(outcome, '$.native_git_write_dispatched') = 0
             END"
        ))
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, workspace_from_row(row)))
        })
        .map_err(sql_error!())?;
    let workspaces = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    drop(statement);

    for (agent, workspace) in workspaces {
        // The shared settlement can write before discovering a bad retained
        // binding. Keep that row's writes and unpublished events together.
        tx.execute_batch("SAVEPOINT recover_workspace_cancel")
            .map_err(sql_error!())?;
        let event_count = events.len();
        let result = workspace
            .map_err(sql_error!())
            .and_then(|workspace| recover_workspace_cancellation(tx, &workspace, now, events));
        match result {
            Ok(()) => tx
                .execute_batch("RELEASE recover_workspace_cancel")
                .map_err(sql_error!())?,
            Err(error) => {
                tx.execute_batch(
                    "ROLLBACK TO recover_workspace_cancel; RELEASE recover_workspace_cancel",
                )
                .map_err(sql_error!())?;
                events.truncate(event_count);
                events.push(insert_daemon_event(
                    tx,
                    now,
                    "workspace.cancel_recovery_skipped",
                    "workspace",
                    None,
                    None,
                    json!({"agent": format_agent_id(agent), "code": error.code}),
                )?);
            }
        }
    }
    Ok(())
}

fn recover_workspace_cancellation(
    tx: &Transaction<'_>,
    workspace: &WorkspacePreparation,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if !no_git_write_creation_cancel(workspace) {
        return Ok(());
    }
    let (start, agent) = preparation_command(tx, workspace)?;
    let agent_num = parse_agent_id(&agent.id)?;
    let marker = workspace.marker();
    let Some(stop_id) = marker.stop_command_id else {
        return Ok(());
    };
    let Some(stop) = load_command_record(tx, stop_id)? else {
        return Ok(());
    };
    let exact_creation = match workspace.creation_reuse(&start.command) {
        Some(true) => {
            workspace.setup_index == workspace.frozen_setup.len()
                && marker.resume_previous.is_some()
        }
        Some(false) => workspace.setup_index == 0,
        None => false,
    };
    let pending_start = matches!(
        start.state,
        CommandState::Accepted | CommandState::Queued | CommandState::Unknown
    );
    let owner_resolved_resume = start.command.verb == "resume" && owner_resolved_failure(&start);
    if !exact_creation
        || !pending_start && !owner_resolved_resume
        || stop.command.verb != "stop"
        || stop.target != Some(agent_num)
        || stop.command.generation != Some(agent.generation)
        || stop.expected_turn_id.is_some()
        || !can_settle_workspace_stop(workspace, &stop, true)
    {
        return Ok(());
    }
    if let Some(linked) = load_linked_command(tx, &start.command.id)?
        && !matches!(
            linked.state,
            CommandState::Accepted
                | CommandState::Queued
                | CommandState::Rejected
                | CommandState::Cancelled
        )
    {
        return Ok(());
    }
    settle_workspace_cancel_tx(
        tx,
        workspace,
        &start.command,
        stop_id,
        &WorkspaceCancelOutcome::Stopped,
        now,
        events,
    )?;
    Ok(())
}

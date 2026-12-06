use super::*;
use eliot_core::ErrorCode;
use eliot_core::{is_attachment_verb, is_request_reply_verb};

mod targetless;

pub(super) type RenderOwnerRules<'a> = dyn Fn(&OwnerRulesDeliveryView, &str) -> Result<String> + 'a;

pub(super) struct SendDispatch<'a> {
    pub(super) input: &'a mut SendInput,
    pub(super) render_owner_rules: &'a RenderOwnerRules<'a>,
}

pub const HARNESS_UPGRADE_PRINCIPAL: &str = "swarm:harness_upgrade";

pub(super) fn harness_upgrade_idle_on(
    connection: &Connection,
    agent: &Agent,
    stop_id: Option<&str>,
) -> Result<bool> {
    if agent.observe_only
        || agent.archived
        || agent.is_harness_check()
        || agent.state != AgentState::Idle
        || agent.active_turn.is_some()
        || !agent.pending.is_empty()
        || agent.native_scope.is_none()
        || agent.native_ref.is_none()
    {
        return Ok(false);
    }
    let agent_id = parse_agent_id(&agent.id)?;
    Ok(send_gate_open(connection, agent_id, agent.generation)?
        && pending_command_ids(connection, agent_id, agent.generation)?
            .iter()
            .all(|id| Some(id.as_str()) == stop_id))
}

/// Open a dispatch: load the command record and reject states that can no
/// longer be dispatched.
fn load_dispatchable_tx(tx: &Transaction<'_>, id: &str) -> Result<CommandRecord> {
    let command = load_command_record(tx, id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("command {id} was not found")))?;
    if !matches!(command.state, CommandState::Accepted | CommandState::Queued) {
        return Err(Error::new(
            ErrorCode::BadState,
            format!(
                "command {} in state {:?} cannot be dispatched",
                command.command.id, command.state
            ),
        ));
    }
    Ok(command)
}

/// Target gates shared by every Agent-bound verb: Agent load, project
/// scope, generation binding, observer control, and provider holds.
fn dispatch_target_tx(tx: &Transaction<'_>, command: &CommandRecord) -> Result<(i64, Agent, i64)> {
    let agent_num = command.target.ok_or_else(|| {
        Error::new(
            ErrorCode::BadState,
            "L1 dispatch requires a concrete Agent target",
        )
    })?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "command target Agent was not found"))?;
    projects::validate_project_command_dispatch_tx(tx, command)?;
    if command.command.principal.starts_with("agent:") {
        let caller = hierarchy::parse_caller(tx, &command.command.principal)?;
        if command.command.verb == "worktree.remove"
            && let Some(binding) = command.command.args.get("manager_cleanup")
        {
            cleanup::require_manager_cleanup_dispatch(tx, &command.command, binding)?;
        } else if command.command.verb != "launch" {
            hierarchy::caller_may_command(tx, &caller, &agent)?;
        }
    }
    let command_generation = command.command.generation.unwrap_or(agent.generation);
    if !is_attachment_verb(command.command.verb.as_str()) {
        observer::require_controlled(&agent)?;
    }
    if matches!(command.command.verb.as_str(), "send" | "steer" | "resume") {
        handoff::require_not_handed_off(tx, agent_num)?;
    }
    if command.command.verb == "resume" {
        switch::require_no_active_checkout_switch(tx, agent_num)?;
        switch::require_checkout_owner_tx(tx, agent.workspace.as_deref(), Some(agent_num))?;
    }
    if command.command.verb == "launch" {
        switch::require_checkout_launch_tx(
            tx,
            &command.command.id,
            agent_num,
            agent.workspace.as_deref(),
            goals::audit_launch_checkout_owner_tx(
                tx,
                &command.command.args,
                &command.command.id,
                agent.workspace.as_deref(),
            )?,
        )?;
    }
    if agent.is_goal_auditor()
        && !matches!(
            command.command.verb.as_str(),
            "launch" | "stop" | "interrupt"
        )
    {
        let launch_id = tx.query_row(
            "SELECT parent_command FROM commands WHERE id=?1 AND verb='send' AND link_kind='send' AND ordinal=0",
            [&command.command.id],
            |row| row.get::<_, String>(0),
        ).optional().map_err(sql_error!())?;
        let Some(launch) = launch_id
            .as_deref()
            .map(|id| load_command(tx, id))
            .transpose()?
            .flatten()
        else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Goal auditor accepts only its linked audit input",
            ));
        };
        if goals::audit_launch_checkout_owner_tx(
            tx,
            &launch.args,
            &launch.id,
            agent.workspace.as_deref(),
        )?
        .is_none()
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Goal auditor has no bound audit launch",
            ));
        }
    }
    if matches!(command.command.verb.as_str(), "launch" | "send" | "steer") {
        provider_holds::require_dispatch_tx(tx, &agent, &command.command)?;
    } else if command.command.verb == "resume" {
        provider_holds::require_model_unheld(tx, &agent)?;
    }
    if !agent.state.is_terminal()
        && matches!(
            command.command.verb.as_str(),
            "send"
                | "steer"
                | "inject"
                | "compact"
                | "fork"
                | "background"
                | "configure"
                | "approve"
                | "deny"
                | "answer"
        )
        && let Some(path) = agent.workspace.as_deref()
    {
        cleanup::require_cache_workspace_unreserved(tx, path).map_err(|error| {
            if error.code == ErrorCode::Busy {
                error.with_where(cleanup::WORKTREE_CACHE_BUSY)
            } else {
                error
            }
        })?;
    }
    Ok((agent_num, agent, command_generation))
}

fn check_start_route(
    tx: &Transaction<'_>,
    agent: &Agent,
    agent_num: i64,
    command: &Command,
    now: i64,
) -> Result<Option<Event>> {
    let current = definitions::resolve_current_route(tx, agent)?;
    let Some(original) = definitions::frozen_binding(agent)? else {
        return Ok(None);
    };
    if original.route_id == current.route_id {
        return Ok(None);
    }
    insert_daemon_command_event(
        tx,
        now,
        "route.binding_repaired",
        Some(agent_num),
        command.generation,
        &command.id,
        json!({
            "severity": "warning",
            "reason": "compatible_route_replacement",
            "previous_route_id": original.route_id,
            "previous_routes_rev": original.routes_rev,
            "current_route_id": current.route_id,
            "current_routes_rev": current.routes_rev,
        }),
    )
    .map(Some)
}

/// Dispatch one `launch`: first generation, native snapshot, and starting
/// state.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn dispatch_launch_tx(
    tx: &Transaction<'_>,
    id: &str,
    command: &CommandRecord,
    agent: &Agent,
    agent_num: i64,
    command_generation: i64,
    native_store: Option<(&Agent, &core::ProfileStoreResult)>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if command.state != CommandState::Accepted
        || agent.generation != 0
        || command_generation != 0
        || agent.state != AgentState::Created
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "launch no longer targets the initial created Agent generation",
        ));
    }
    workspace::gate_workspace_start(tx, agent, &command.command, 1)?;
    events.extend(check_start_route(
        tx,
        agent,
        agent_num,
        &command.command,
        now,
    )?);
    capacity::require_reservation_tx(tx, agent_num, 1)?;
    events.extend(super::restart_queue::retire_sealed(
        tx,
        agent_num,
        agent.generation,
        None,
        "restart_native_subject_changed",
        now,
    )?);
    let snapshot = native_store
        .map(|(expected, binding)| {
            workspace::launch_snapshot_with_native_store(agent, expected, binding, id)
        })
        .transpose()?;
    let token = format!("{}{}", Ulid::generate(), Ulid::generate());
    let changed = db!(tx.execute(
        "UPDATE agents SET generation = 1, state = 'starting', token = ?1,
                                 updated_at = ?2,
                                 custody_namespace = (SELECT namespace FROM custody_binding WHERE singleton = 1),
                                 profile_snapshot = COALESCE(?3, profile_snapshot)
             WHERE id = ?4 AND generation = 0 AND state = 'created'",
        params![token, now, snapshot, agent_num],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "launch target changed before its generation token was committed",
        ));
    }
    let switch_launch: bool = tx
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM commands
                 WHERE id = ?1 AND link_kind = 'switch' AND ordinal = 0
             )",
            [id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    super::result_page::record_generation_reason_tx(
        tx,
        agent_num,
        1,
        if switch_launch {
            eliot_core::api::GenerationReason::Switch
        } else {
            eliot_core::api::GenerationReason::Launch
        },
    )?;
    if agent.chat {
        db!(tx.execute("UPDATE artifacts SET generation=1,body=json_set(body,'$.generation',1) WHERE agent=?1 AND generation=0 AND json_extract(body,'$.purpose')='Swarm chat directory'",[agent_num]));
    }
    install_initial_source_plan(tx, agent_num, 1, now)?;
    update_command_state(tx, id, CommandState::Dispatched, None, Some(1), now)?;
    events.push(insert_daemon_event_for_command(
        tx,
        id,
        DaemonEventInput::new(
            now,
            "agent.starting",
            "agent",
            Some(agent_num),
            Some(1),
            json!({"agent_id": agent.id, "command_id": id}),
        ),
    )?);
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.dispatched",
        Some(agent_num),
        Some(1),
        id,
        json!({"command_id": id, "verb": "launch"}),
    )?);
    Ok(())
}

/// The Owner-rules snapshot a Resume freezes for its new generation; `None`
/// carries no rules.
#[derive(Clone, Copy)]
pub(crate) struct ResumeOwnerRules<'a>(pub(crate) Option<&'a core::api::OwnerRulesDeliveryView>);

/// Dispatch one `resume`: close the old generation, carry the native
/// subject forward, and cancel superseded commands.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn dispatch_resume_tx(
    tx: &Transaction<'_>,
    id: &str,
    command: &CommandRecord,
    agent: &Agent,
    agent_num: i64,
    command_generation: i64,
    refreshed_profile_snapshot: Option<&Value>,
    owner_rules: ResumeOwnerRules<'_>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let old_generation = command_generation;
    let restart_resume = super::result_page::is_restart_resume_intent_tx(tx, id)?;
    cleanup::require_no_cleanup_attempt(tx, agent)?;
    if let Some(path) = agent.workspace.as_deref() {
        cleanup::require_cache_workspace_unreserved(tx, path)?;
    }
    if !matches!(command.state, CommandState::Accepted | CommandState::Queued)
        || command_generation != agent.generation
        || command
            .command
            .expected_generation
            .is_some_and(|expected| expected != agent.generation)
        || !matches!(
            agent.state,
            AgentState::Stopped | AgentState::Failed | AgentState::Lost
        )
        || agent.active_turn.is_some()
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "resume no longer targets the captured terminal Agent generation",
        ));
    }
    // Control-verb support is owned by the PluginHost manifest
    // check; only generation, state and pending work are rechecked.
    super::native_session_failure::require_usable(tx, agent)?;
    require_resolved_start(tx, agent_num)?;
    if has_pending_resume_tx(tx, agent_num, old_generation, id)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "another pending resume targets this Agent generation",
        ));
    }
    if stop_fences_resume_tx(tx, agent_num, old_generation)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "a dispatched Stop, or an unknown Stop without proven owned exit, still targets this Agent generation",
        ));
    }
    if restart_resume
        && (capacity::owner_stop_fences_restart_resume_tx(tx, agent_num, old_generation)?
            || capacity::restart_ancestor_fences_resume_tx(tx, agent_num)?)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "restart Resume is fenced by an Owner Stop or an unresolved ancestor",
        ));
    }
    let native_scope = agent
        .native_scope
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unsupported,
                "resume has no retained native subject",
            )
        })?;
    let native_ref = agent
        .native_ref
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unsupported,
                "resume has no retained native subject",
            )
        })?;
    super::config_overlay::require_settled_native_configure(tx, agent, agent_num)?;
    let next_generation = agent.generation.checked_add(1).ok_or_else(|| {
        Error::new(
            ErrorCode::BadState,
            "Agent generation cannot be incremented",
        )
    })?;
    let restart_fresh_native = if restart_resume
        && let Some(text) = capacity::restart_initial_launch_input(tx, agent_num, old_generation)?
    {
        let linked = load_linked_command(tx, id)?;
        if !linked.is_some_and(|send| {
            send.generation == Some(next_generation)
                && matches!(send.state, CommandState::Accepted | CommandState::Queued)
                && send.args.get("text").and_then(Value::as_str) == Some(text.as_str())
        }) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "restart first input no longer matches its exact retained launch SEND",
            ));
        }
        true
    } else {
        false
    };
    workspace::gate_workspace_start(tx, agent, &command.command, next_generation)?;
    events.extend(check_start_route(
        tx,
        agent,
        agent_num,
        &command.command,
        now,
    )?);
    capacity::require_reservation_tx(tx, agent_num, next_generation)?;
    for old_id in pending_command_ids(tx, agent_num, agent.generation)? {
        if old_id == id || super::restart_queue::is_parked(tx, &old_id)? {
            continue;
        }
        let outcome = json!({"reason": "generation_resumed"});
        update_command_state(
            tx,
            &old_id,
            CommandState::Cancelled,
            Some(&outcome),
            None,
            now,
        )?;
        events.push(insert_daemon_command_event(
            tx,
            now,
            "command.cancelled",
            Some(agent_num),
            Some(agent.generation),
            &old_id,
            json!({"command_id": old_id, "reason": "generation_resumed"}),
        )?);
    }
    db!(tx.execute(
        "UPDATE source_state SET state = 'closed', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND state = 'open' AND source NOT IN ('os', 'git', 'workspace_process')",
        params![now, agent_num, agent.generation],
    ));
    stale_generation_requests(tx, agent_num, agent.generation)?;
    let token = format!("{}{}", Ulid::generate(), Ulid::generate());
    let changed = db!(tx.execute(
        "UPDATE agents
         SET generation = ?1, state = 'starting', active_turn = NULL,
             pending = '[]', token = ?2, updated_at = ?3,
             native_scope = CASE WHEN ?8 THEN NULL ELSE native_scope END,
             native_ref = CASE WHEN ?8 THEN NULL ELSE native_ref END,
             profile_snapshot = COALESCE(?9, profile_snapshot),
             custody_namespace = (SELECT namespace FROM custody_binding WHERE singleton = 1)
         WHERE id = ?4 AND generation = ?5
           AND state IN ('stopped', 'failed', 'lost')
           AND active_turn IS NULL AND native_scope = ?6 AND native_ref = ?7",
        params![
            next_generation,
            token,
            now,
            agent_num,
            agent.generation,
            native_scope,
            native_ref,
            restart_fresh_native,
            refreshed_profile_snapshot.map(encode_json).transpose()?
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "resume target changed before its new generation was committed",
        ));
    }
    super::freeze_generation_owner_rules_tx(tx, agent_num, next_generation, owner_rules.0)?;
    if agent.chat
        && let Some(workspace) = agent.workspace.as_deref()
    {
        db!(tx.execute(
            "UPDATE artifacts
             SET generation = ?1, body = json_set(body, '$.generation', ?1)
             WHERE agent = ?2 AND generation = ?3 AND path = ?4
               AND json_extract(body, '$.agent') = ?5
               AND json_extract(body, '$.generation') = ?3
               AND json_extract(body, '$.path') = ?4
               AND json_extract(body, '$.kind') = 'other'
               AND json_extract(body, '$.purpose') = 'Swarm chat directory'
               AND json_extract(body, '$.state') = 'registered'",
            params![
                next_generation,
                agent_num,
                old_generation,
                workspace,
                agent.id
            ],
        ));
    }
    coordination::sync_owner_wait_tx(
        tx,
        &format!("handoff:agent:{}:{old_generation}", agent.id),
        None,
        now,
    )?;
    Store::inherit_handoff_lineage_tx(tx, agent_num, old_generation, next_generation)?;
    let reason = if restart_resume {
        eliot_core::api::GenerationReason::RestartResume
    } else if command.command.principal == "owner" {
        eliot_core::api::GenerationReason::OwnerResume
    } else if command.command.principal.starts_with("agent:") {
        eliot_core::api::GenerationReason::AgentResume
    } else {
        eliot_core::api::GenerationReason::Unknown
    };
    super::result_page::record_generation_reason_tx(tx, agent_num, next_generation, reason)?;
    // A new generation explicitly inherits the previous generation's latest
    // overlay as its own revision 1 with `inherited_from` provenance, so a
    // `resume` never silently reverts to the frozen snapshot and the new
    // generation's readback shows what it runs under. A qualified executable
    // refresh changes only the binary of the existing process profile.
    // Generations without an overlay start at revision 0 with no row.
    let inherited = current_config_revision_tx(tx, agent_num, old_generation)?;
    if inherited > 0 {
        let source =
            get_agent_config_tx(tx, agent_num, old_generation, inherited)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "resume source overlay disappeared before inheritance",
                )
            })?;
        let requested = encode_json(&json!({
            "model": source.requested_model,
            "effort": source.requested_effort,
        }))?;
        let effective = encode_json(&json!({
            "model": source.model,
            "effort": source.effort,
        }))?;
        db!(tx.execute(
            "INSERT INTO agent_config(agent, generation, revision, requested, effective, application, provenance, command_id, created_at)
             VALUES (?1, ?2, 1, ?3, ?4, 'next_turn', 'inherited_from', ?5, ?6)",
            params![agent_num, next_generation, requested, effective, id, now],
        ));
        db!(tx.execute(
            "UPDATE commands SET config_revision = 1 WHERE id = ?1",
            [id],
        ));
    }
    project_assignment::advance_resume(tx, agent, agent_num, next_generation, id)?;
    super::work_truth::inherit_work_task_generation_tx(
        tx,
        (agent_num, old_generation),
        (agent_num, next_generation),
        now,
    )?;
    super::goals::advance_resume_tx(
        tx,
        agent_num,
        old_generation,
        next_generation,
        reason,
        now,
        events,
    )?;
    install_initial_source_plan(tx, agent_num, next_generation, now)?;
    let dispatch_outcome = restart_fresh_native.then(|| json!({"restart_fresh_native": true}));
    update_command_state(
        tx,
        id,
        CommandState::Dispatched,
        dispatch_outcome.as_ref(),
        Some(next_generation),
        now,
    )?;
    events.push(insert_daemon_event_for_command(
        tx,
        id,
        DaemonEventInput::new(
            now,
            "agent.starting",
            "agent",
            Some(agent_num),
            Some(next_generation),
            json!({
                "agent_id": agent.id,
                "command_id": id,
                "resume_from": (!restart_fresh_native).then(|| json!({
                    "native_scope": native_scope,
                    "native_ref": native_ref
                })),
                "restart_fresh_native": restart_fresh_native,
            }),
        ),
    )?);
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.dispatched",
        Some(agent_num),
        Some(next_generation),
        id,
        json!({"command_id": id, "verb": "resume"}),
    )?);
    if let Some(snapshot) = refreshed_profile_snapshot
        && let Some(version) = snapshot["cmd_version"].as_str()
    {
        events.push(insert_daemon_event(
            tx,
            now,
            "x.user.notify",
            "daemon",
            Some(agent_num),
            Some(next_generation),
            json!({
                "title": "Harness upgrade",
                "message": format!("Resuming {} on qualified {} {} with its retained session.", agent.id, agent.harness, version),
            }),
        )?);
    }
    Ok(())
}

/// Dispatch one `worktree.remove`: same-repository writes fence it, and a
/// still-accepted command queues instead of dispatching. Returns the queued
/// command when the caller must commit early.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn dispatch_worktree_remove_tx(
    tx: &Transaction<'_>,
    id: &str,
    command: &CommandRecord,
    agent: &Agent,
    agent_num: i64,
    command_generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<Command>> {
    let mut workspace = workspace::load_workspace(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "managed worktree was not found"))?;
    workspace::require_workspace_removable(
        tx,
        agent,
        &workspace,
        now,
        command.command.args["refused_launch_command"].is_string(),
    )?;
    if command_generation != agent.generation
        || command
            .command
            .args
            .get("target_generation")
            .and_then(Value::as_i64)
            != Some(workspace.target_generation)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "worktree removal binding changed",
        ));
    }
    if repo_git_write_blocked_tx(tx, id, &workspace.repo_common_dir)? {
        queue_repository_write_tx(tx, command, now, events)?;
        let queued = load_command(tx, id)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "queued removal disappeared"))?;
        return Ok(Some(queued));
    }
    let old = workspace.clone();
    workspace.phase = WorkspacePhase::Removing;
    let mut marker = json!({"stage": "removal", "command_id": id, "previous_phase": old.phase,
        "native_git_write_dispatched": false});
    workspace::preserve_workspace_stop_id(old.outcome.as_ref(), &mut marker);
    workspace.outcome = Some(marker);
    workspace.updated_at = now;
    workspace::persist_workspace(tx, &old, &workspace)?;
    update_command_state(tx, id, CommandState::Dispatched, None, None, now)?;
    events.push(workspace::workspace_event(tx, &workspace, now)?);
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.dispatched",
        Some(agent_num),
        Some(agent.generation),
        id,
        json!({"command_id": id, "verb": "worktree.remove"}),
    )?);
    Ok(None)
}

fn queue_repository_write_tx(
    tx: &Transaction<'_>,
    command: &CommandRecord,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if command.state != CommandState::Accepted {
        return Ok(());
    }
    let command_id = &command.command.id;
    let cause = "same_repository_write_pending";
    let outcome = json!({
        "code": CommandState::Queued,
        "cause": cause,
        "message": "Another Git write or restore in this repository must clear first.",
        "where": "store.dispatch.repository_write",
        "origin": core::FailureOrigin::Swarm,
    });
    update_command_state(
        tx,
        command_id,
        CommandState::Queued,
        Some(&outcome),
        None,
        now,
    )?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.queued",
        command.target,
        command.command.generation,
        command_id,
        json!({"command_id": command_id, "verb": command.command.verb, "reason": cause}),
    )?);
    Ok(())
}

/// Dispatch one `send`: generation, turn, settings-lane, and FIFO gates,
/// then input claiming and the frozen configuration revision. Returns the
/// queued command when a gate is not yet open.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn dispatch_send_tx(
    tx: &Transaction<'_>,
    id: &str,
    command: &mut CommandRecord,
    agent: &Agent,
    agent_num: i64,
    command_generation: i64,
    now: i64,
    send: Option<SendDispatch<'_>>,
    events: &mut Vec<Event>,
) -> Result<Option<Command>> {
    if command_generation != agent.generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            format!(
                "command targets generation {command_generation}, current is {}",
                agent.generation
            ),
        ));
    }
    if command
        .expected_turn_id
        .as_deref()
        .is_some_and(|expected| agent.active_turn.as_deref() != Some(expected))
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "send command's captured turn is no longer current",
        ));
    }
    if agent.is_terminal() {
        return Err(Error::new(
            ErrorCode::BadState,
            "cannot dispatch input to a terminal Agent",
        ));
    }
    source_batches::require_stream_input(tx, agent, agent_num)?;
    let ready = send_input_gate_open(tx, agent_num, agent.generation)?
        && !super::restart_queue::pending_before_resume(tx, agent_num, agent)?;
    let earliest = earliest_pending_send(tx, agent_num, agent.generation)?;
    // Shared admission order: only a configure admitted no later
    // than this send holds the settings lane. A later configure
    // never blocks an earlier send, so a send dispatched now
    // always carries the revision current at its own dispatch.
    let own_key = command_admission_key(tx, id)?;
    let settings_held = earliest_pending_configure_key(tx, agent_num, agent.generation)?
        .is_some_and(|(_, created_at, rowid)| (created_at, rowid) <= own_key);
    if !ready || settings_held || earliest.as_deref().is_some_and(|first| first != id) {
        if command.state == CommandState::Accepted {
            update_command_state(tx, id, CommandState::Queued, None, None, now)?;
            events.push(insert_daemon_command_event(
                tx,
                now,
                "command.queued",
                Some(agent_num),
                Some(agent.generation),
                id,
                json!({"command_id": id, "verb": "send"}),
            )?);
        }
        let queued = load_command_record(tx, id)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "queued command disappeared"))?;
        return Ok(Some(queued.command));
    }
    let claimed_input = if let Some(send) = &send {
        bind_send_owner_rules_tx(
            tx,
            agent_num,
            &mut command.command,
            send.render_owner_rules,
            now,
        )?;
        context::claim_next_input_tx(tx, agent_num, agent, &command.command, now, events)?
    } else {
        SendInput::default()
    };
    // Freeze the revision this send runs under: the latest
    // retained revision at its own dispatch. A retry or
    // reassociation keeps this stamp, so a send committed
    // before an overlay never runs under newer configuration.
    let revision = current_config_revision_tx(tx, agent_num, agent.generation)?;
    let assignment_usage = usage::send_assignment_usage(tx, agent)?;
    db!(tx.execute(
        "UPDATE commands SET config_revision = ?1, assignment_usage = ?2 WHERE id = ?3",
        params![revision, assignment_usage, id],
    ));
    let mut send_args = context::send_args(&command.command.args, &claimed_input.context_items)?;
    if let Some(text) = &claimed_input.text_with_mail {
        send_args["text"] = json!(text);
    }
    check_rpc_frame(
        "agent.command",
        &json!({
            "agent_id": agent.id,
            "generation": agent.generation,
            "command_id": id,
            "verb": "send",
            "args": send_args,
        }),
    )?;
    update_command_state(tx, id, CommandState::Dispatched, None, None, now)?;
    super::restart_queue::consume_on_dispatch(tx, id)?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.dispatched",
        Some(agent_num),
        Some(agent.generation),
        id,
        json!({"command_id": id, "verb": "send"}),
    )?);
    if let Some(send) = send {
        *send.input = claimed_input;
    }
    Ok(None)
}

/// Dispatch one `stop`: generation and turn binding, then state change.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn dispatch_stop_tx(
    tx: &Transaction<'_>,
    id: &str,
    command: &CommandRecord,
    agent: &Agent,
    agent_num: i64,
    command_generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if command_generation != agent.generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            format!(
                "command targets generation {command_generation}, current is {}",
                agent.generation
            ),
        ));
    }
    super::switch::require_unused_switch_successor(tx, id, agent)?;
    super::launch_refusal::require_refused_launch_stop(tx, &command.command, agent)?;
    if command.command.principal == HARNESS_UPGRADE_PRINCIPAL {
        if !harness_upgrade_idle_on(tx, agent, Some(id))? {
            return Err(Error::new(
                ErrorCode::BadState,
                "harness upgrade is waiting for an idle Agent with settled input",
            ));
        }
        let binding = serde_json::from_value(command.command.args["qualification"].clone())
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "harness upgrade lost its qualification",
                )
            })?;
        definitions::refreshed_resume_profile_snapshot(tx, agent, &binding)?;
    }
    let turn = if command.command.principal == "owner" {
        admission::owner_control_turn(tx, agent)?
    } else {
        agent.active_turn.clone()
    };
    if command
        .expected_turn_id
        .as_deref()
        .is_some_and(|expected| turn.as_deref() != Some(expected))
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "stop command's captured turn is no longer current",
        ));
    }
    // Freeze the active turn at dispatch even when the caller did not supply
    // an expected_turn_id. The source may end and clear active_turn before
    // the stop effect commits; this binding lets a proven Owner stop classify
    // only the turn it actually interrupted.
    if command.expected_turn_id.is_none()
        && let Some(turn_id) = turn.as_deref()
    {
        db!(tx.execute(
            "UPDATE commands SET expected_turn_id = ?1
             WHERE id = ?2 AND state IN ('accepted', 'queued')",
            params![turn_id, id],
        ));
    }
    if core::StopCommandArgs::retained(&command.command.args).force != Some(true)
        && has_in_flight_stop_tx(tx, agent_num, agent.generation)?
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "another stop is unresolved for this generation",
        ));
    }
    update_command_state(tx, id, CommandState::Dispatched, None, None, now)?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.dispatched",
        Some(agent_num),
        Some(agent.generation),
        id,
        json!({"command_id": id, "verb": "stop", "live_at_dispatch": !agent.is_terminal()}),
    )?);
    Ok(())
}

/// Dispatch one `configure`: the settings lane holds behind earlier
/// configures and unresolved sends. Returns the queued command when the
/// lane is held.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn dispatch_configure_tx(
    tx: &Transaction<'_>,
    id: &str,
    command: &CommandRecord,
    agent: &Agent,
    agent_num: i64,
    command_generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<Command>> {
    if command_generation != agent.generation
        || command
            .command
            .expected_generation
            .is_some_and(|expected| expected != agent.generation)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            format!(
                "configure targets generation {command_generation}, current is {}",
                agent.generation
            ),
        ));
    }
    if agent.is_terminal()
        || !matches!(
            agent.state,
            AgentState::Idle | AgentState::Busy | AgentState::Waiting
        )
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "configure requires a live Agent generation with a native session",
        ));
    }
    let uses_native_session =
        eliot_core::api::configure_uses_native_session(&agent.harness, &command.command.args);
    if uses_native_session {
        require_no_in_flight_stop(tx, agent_num, agent.generation)?;
    }
    // Shared admission order: an earlier configure still pending
    // holds the lane, and earlier send input that has not frozen
    // its revision or association holds it too. The Router waits
    // for the lane release and redispatches; a queued configure
    // keeps its admission and assigns its revision only when it
    // actually applies.
    let own_key = command_admission_key(tx, id)?;
    let earliest = earliest_pending_configure_key(tx, agent_num, agent.generation)?;
    let earlier_configure = earliest.as_ref().is_some_and(|(first, _, _)| first != id);
    let earlier_send = earliest_unresolved_send_key(tx, agent_num, agent.generation)?
        .is_some_and(|(_, created_at, rowid)| (created_at, rowid) < own_key);
    if earlier_send && uses_native_session {
        return Err(Error::new(
            ErrorCode::Busy,
            "native configure requires no pending input; retry between turns",
        ));
    }
    let waiting_for_idle = uses_native_session
        && eliot_core::api::HarnessCapabilities::of(&agent.harness).configure_requires_idle_turn
        && (agent.state != AgentState::Idle || agent.active_turn.is_some());
    if earlier_configure || earlier_send || waiting_for_idle {
        if command.state == CommandState::Accepted {
            update_command_state(tx, id, CommandState::Queued, None, None, now)?;
            events.push(insert_daemon_command_event(
                tx,
                now,
                "command.queued",
                Some(agent_num),
                Some(agent.generation),
                id,
                json!({"command_id": id, "verb": "configure"}),
            )?);
        }
        let queued = load_command_record(tx, id)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "queued command disappeared"))?;
        return Ok(Some(queued.command));
    }
    check_rpc_frame(
        "agent.command",
        &json!({
            "agent_id": agent.id,
            "generation": agent.generation,
            "command_id": id,
            "verb": "configure",
            "args": command.command.args,
        }),
    )?;
    update_command_state(tx, id, CommandState::Dispatched, None, None, now)?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.dispatched",
        Some(agent_num),
        Some(agent.generation),
        id,
        json!({"command_id": id, "verb": "configure"}),
    )?);
    Ok(None)
}

fn require_no_in_flight_stop(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<()> {
    if has_in_flight_stop_tx(tx, agent, generation)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "native control is fenced by an unresolved stop for this generation",
        ));
    }
    Ok(())
}

/// Dispatch one active-turn `inject`: expiry settles rejected, otherwise the
/// context is claimed. Queued injects are never dispatched directly.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn dispatch_inject_tx(
    tx: &Transaction<'_>,
    id: &str,
    command: &CommandRecord,
    agent: &Agent,
    agent_num: i64,
    command_generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let args = context::decode_inject_args(&command.command.args)?;
    if args.point == InjectPoint::NextInput
        && command
            .command
            .outcome
            .as_ref()
            .is_some_and(|value| value["delivery"] == "moved")
    {
        return Ok(());
    }
    if args.point != InjectPoint::ActiveTurn {
        return Err(Error::new(
            ErrorCode::BadState,
            "queued inject commands are claimed, not dispatched directly",
        ));
    }
    if command_generation != agent.generation
        || command
            .command
            .expected_generation
            .is_some_and(|expected| expected != agent.generation)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "active_turn inject targets a stale Agent generation",
        ));
    }
    require_no_in_flight_stop(tx, agent_num, agent.generation)?;
    if !matches!(agent.state, AgentState::Busy | AgentState::Waiting) {
        return Err(Error::new(
            ErrorCode::BadState,
            "active_turn inject requires a busy or waiting Agent",
        ));
    }
    let turn_id = command.command.turn_id.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "active_turn inject has no captured turn",
        )
    })?;
    if command
        .expected_turn_id
        .as_deref()
        .is_some_and(|expected| expected != turn_id)
        || agent.active_turn.as_deref() != Some(turn_id)
        || !context::turn_accepts_context_tx(tx, agent_num, agent.generation, turn_id)?
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "active_turn inject no longer targets the exact active turn",
        ));
    }
    if command.command.request_id.is_some() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "active_turn inject unexpectedly has a native request id",
        ));
    }
    handoff::require_not_handed_off(tx, parse_agent_id(&agent.id)?)?;
    provider_holds::require_dispatch_tx(tx, agent, &command.command)?;
    if args
        .expires_at_ms
        .is_some_and(|expires_at| expires_at <= now)
    {
        let outcome = json!({"code": "expired"});
        update_command_state(tx, id, CommandState::Rejected, Some(&outcome), None, now)?;
        events.push(insert_daemon_command_event(
            tx,
            now,
            "command.rejected",
            Some(agent_num),
            Some(agent.generation),
            id,
            json!({"command_id": id, "state": "rejected", "outcome": outcome}),
        )?);
    } else {
        check_rpc_frame(
            "agent.command",
            &json!({
                "agent_id": agent.id,
                "generation": agent.generation,
                "command_id": id,
                "verb": "inject",
                "turn_id": turn_id,
                "args": command.command.args,
            }),
        )?;
        context::claim_context_tx(
            tx,
            id,
            context::ContextConsumer {
                id,
                point: InjectPoint::ActiveTurn,
            },
            agent_num,
            agent.generation,
            now,
            events,
        )?;
    }
    Ok(())
}

/// Dispatch one turn-control command (`steer`, `interrupt`, `approve`,
/// `deny`, `answer`): recheck the captured turn and pending request.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn dispatch_control_tx(
    tx: &Transaction<'_>,
    id: &str,
    command: &CommandRecord,
    agent: &Agent,
    agent_num: i64,
    command_generation: i64,
    stop_prelude: bool,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    admission::require_reply_authority(&command.command.principal, &command.command.verb, agent)?;
    if command_generation != agent.generation
        || command
            .command
            .expected_generation
            .is_some_and(|expected| expected != agent.generation)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "control command targets a stale Agent generation",
        ));
    }
    if !stop_prelude {
        require_no_in_flight_stop(tx, agent_num, agent.generation)?;
    }
    // Control-verb support is owned by the PluginHost manifest
    // check; only generation, state, turn and request are rechecked.
    let owner_interrupt = command.command.is_owner_interrupt();
    if !owner_interrupt && !matches!(agent.state, AgentState::Busy | AgentState::Waiting) {
        return Err(Error::new(
            ErrorCode::BadState,
            "control command requires a busy or waiting Agent",
        ));
    }
    let turn_id = command.command.turn_id.as_deref();
    let current_turn = if owner_interrupt {
        if agent.native_ref.is_none() || agent.is_terminal() {
            return Err(Error::new(
                ErrorCode::BadState,
                "interrupt requires a live controlled native session",
            ));
        }
        admission::owner_control_turn(tx, agent)?
    } else {
        if turn_id.is_none() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "control command has no captured turn",
            ));
        }
        agent.active_turn.clone()
    };
    if command
        .expected_turn_id
        .as_deref()
        .is_some_and(|expected| turn_id != Some(expected))
        || current_turn.as_deref() != turn_id
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "control command no longer targets the exact active turn",
        ));
    }
    if command.command.verb == "interrupt"
        && let Some(turn_id) = turn_id
    {
        attention_lookup::guard_attention_interrupt(tx, agent_num, agent.generation, turn_id, id)?;
    }
    if is_request_reply_verb(command.command.verb.as_str()) {
        let request_id = command.command.request_id.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "request reply has no captured request id",
            )
        })?;
        let Some((pending, state)) =
            load_pending_request(tx, agent_num, agent.generation, request_id)?
        else {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "captured native request is no longer present",
            ));
        };
        if state != "pending"
            || Some(pending.turn_id.as_str()) != turn_id
            || !agent.pending.contains(&pending)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "request reply no longer matches its exact pending request",
            ));
        }
        if has_open_request_reply(tx, agent_num, agent.generation, request_id, Some(id))? {
            return Err(Error::new(
                ErrorCode::BadState,
                "another reply command is unresolved for this native request",
            ));
        }
    } else if command.command.request_id.is_some() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "turn control unexpectedly has a native request id",
        ));
    }
    let mut params = json!({
        "agent_id": agent.id,
        "generation": agent.generation,
        "command_id": id,
        "verb": command.command.verb,
        "turn_id": turn_id,
        "args": command.command.args,
    });
    if let Some(request_id) = command.command.request_id.as_deref() {
        params["request_id"] = Value::String(request_id.to_owned());
    }
    check_rpc_frame("agent.command", &params)?;
    if command.command.verb == "interrupt"
        && native_events::explicit_input_principal(&command.command.principal)
    {
        db!(tx.execute(
            "UPDATE agents SET native_wake_interrupted_generation = ?1 WHERE id = ?2",
            params![agent.generation, agent_num],
        ));
    }
    update_command_state(tx, id, CommandState::Dispatched, None, None, now)?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.dispatched",
        Some(agent_num),
        Some(agent.generation),
        id,
        json!({
            "command_id": id,
            "verb": command.command.verb,
            "turn_id": turn_id,
            "request_id": command.command.request_id
        }),
    )?);
    Ok(())
}

impl Store {
    /// Fence the exact unresolved Owner interrupt's generation before the
    /// daemon escalates to the existing force-stop custody path.
    pub fn dispatch_interrupt_stop(
        &mut self,
        interrupt_id: &str,
        runtime_unavailable: bool,
        now: i64,
    ) -> Result<Option<Change<(Agent, Command)>>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let interrupt = load_command_record(&tx, interrupt_id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "interrupt command was not found")
            })?;
            let (Some(agent_num), Some(generation)) =
                (interrupt.target, interrupt.command.generation)
            else {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "interrupt has no generation binding",
                ));
            };
            let agent = load_agent_by_num(&tx, agent_num)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "interrupt target Agent was not found")
            })?;
            observer::require_controlled(&agent)?;
            if !interrupt.command.is_owner_interrupt()
                || !(interrupt.state == CommandState::Dispatched
                    || (runtime_unavailable && interrupt.state == CommandState::Unknown))
                || agent.generation != generation
                || (!runtime_unavailable && agent.is_terminal())
                || admission::owner_control_turn(&tx, &agent)? != interrupt.command.turn_id
                || (interrupt.command.turn_id.is_none()
                    && (!runtime_unavailable
                        || has_pending_send_input(&tx, agent_num, generation)?))
            {
                return Ok(None);
            }
            let mut request = SubmitCommand::new(Ulid::generate().to_string(), "stop");
            request.target = Some(agent.id.clone());
            request.expected_generation = Some(generation);
            request
                .expected_turn_id
                .clone_from(&interrupt.command.turn_id);
            request.args = json!(core::StopCommandArgs {
                force: Some(true),
                interrupt_runtime_unavailable: Some(runtime_unavailable),
            });
            let mut events = Vec::new();
            admission::admit_stop_member(
                &tx,
                "owner",
                &request,
                &admission::command_payload_digest(&request)?,
                &agent,
                now,
                &mut events,
            )?;
            db!(tx.execute(
                "UPDATE commands SET parent_command = ?1, link_kind = 'interrupt_stop', ordinal = 0
                 WHERE id = ?2",
                params![interrupt_id, request.id],
            ));
            let stop = load_dispatchable_tx(&tx, &request.id)?;
            dispatch_stop_tx(
                &tx,
                &request.id,
                &stop,
                &agent,
                agent_num,
                generation,
                now,
                &mut events,
            )?;
            let value = load_command(&tx, &request.id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "interrupt fallback stop disappeared",
                )
            })?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Some(Change {
                value: (agent, value),
                events,
            }))
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Admit and dispatch the one interrupt authorized by an already-dispatched
    /// graceful stop. Public command submission cannot create this child.
    pub fn dispatch_stop_interrupt(&mut self, stop_id: &str, now: i64) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let stop = load_command_record(&tx, stop_id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "stop command was not found"))?;
            let (Some(agent_num), Some(generation)) = (stop.target, stop.command.generation) else {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "stop has no captured generation",
                ));
            };
            if stop.command.verb != "stop"
                || stop.state != CommandState::Dispatched
                || core::StopCommandArgs::retained(&stop.command.args).force == Some(true)
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "interrupt requires a dispatched graceful stop",
                ));
            }
            let already_attempted: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM commands
                     WHERE parent_command = ?1 AND link_kind = 'stop_interrupt')",
                    [stop_id],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if already_attempted {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "stop interrupt was already dispatched",
                ));
            }
            let agent = load_agent_by_num(&tx, agent_num)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "stop target Agent was not found")
            })?;
            observer::require_controlled(&agent)?;
            let current_turn = if stop.command.principal == "owner" {
                admission::owner_control_turn(&tx, &agent)?
            } else {
                agent.active_turn.clone()
            };
            if current_turn.is_none() || current_turn != stop.expected_turn_id {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "stop interrupt no longer targets the captured turn",
                ));
            }
            let mut request = SubmitCommand::new(Ulid::generate().to_string(), "interrupt");
            request.target = Some(agent.id.clone());
            request.expected_generation = Some(generation);
            request.expected_turn_id = current_turn;
            let mut events = Vec::new();
            admission::admit_control_tx(
                &tx,
                &stop.command.principal,
                &request,
                &admission::command_payload_digest(&request)?,
                Some(stop_id),
                now,
                &mut events,
            )?;
            let interrupt = load_dispatchable_tx(&tx, &request.id)?;
            dispatch_control_tx(
                &tx,
                &request.id,
                &interrupt,
                &agent,
                agent_num,
                generation,
                true,
                now,
                &mut events,
            )?;
            let value = load_command(&tx, &request.id)?.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "stop interrupt disappeared")
            })?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change { value, events })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub(super) fn dispatch_inner(
        &mut self,
        id: &str,
        now: i64,
        native_store: Option<(&Agent, &core::ProfileStoreResult)>,
        resume_executable: Option<(&Agent, &core::api::RouteQualificationBinding)>,
        send: Option<SendDispatch<'_>>,
        resume_owner_rules: Option<ResumeOwnerRules<'_>>,
    ) -> Result<Change<Command>> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut command = load_dispatchable_tx(&tx, id)?;
        if remote_managers::is_remote(&command.command.principal) {
            let remote = command_cause_tx(&tx, id)?.and_then(|cause| cause.remote_call);
            remote_managers::check_command(
                &tx,
                self.remote_manager_policy.as_deref(),
                &command.command.principal,
                &command.command.verb,
                command.command.target.as_deref(),
                command.command.generation,
                remote.as_ref(),
            )?;
        }
        project_assignment::check_dispatch(&tx, &command)?;
        let mut events = Vec::new();
        if native_store.is_some() && command.command.verb != "launch" {
            return Err(Error::new(
                ErrorCode::BadState,
                "native store binding can be appended only at launch dispatch",
            ));
        }
        if resume_executable.is_some() && command.command.verb != "resume" {
            return Err(Error::new(
                ErrorCode::BadState,
                "resume executable refresh can be applied only at Resume dispatch",
            ));
        }
        if let Some(command) = targetless::dispatch_tx(&tx, id, &command, now, &mut events)? {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value: command,
                events,
            });
        }
        if handoff::gate_tx(&tx, &command, now, &mut events)? {
            let value = load_command(&tx, id)?
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "handoff child missing"))?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change { value, events });
        }
        let (agent_num, agent, command_generation) = dispatch_target_tx(&tx, &command)?;
        let refreshed_profile_snapshot =
            if let Some((expected_agent, qualification)) = resume_executable {
                if expected_agent.id != agent.id
                    || expected_agent.generation != command_generation
                    || expected_agent.generation != agent.generation
                    || expected_agent.harness != agent.harness
                    || expected_agent.profile != agent.profile
                    || expected_agent.native_scope != agent.native_scope
                    || expected_agent.native_ref != agent.native_ref
                    || expected_agent.profile_snapshot != agent.profile_snapshot
                    || command.command.target.as_deref() != Some(expected_agent.id.as_str())
                    || command.command.generation != Some(expected_agent.generation)
                {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "Resume executable refresh no longer matches its observed Agent subject",
                    ));
                }
                Some(definitions::refreshed_resume_profile_snapshot(
                    &tx,
                    &agent,
                    qualification,
                )?)
            } else {
                None
            };
        // A safe-point steer has no direct native effect: it stays pending for
        // the hook claim of its exact turn, which applies the rule-action gate.
        if command.command.verb == "steer" && agent.steers_at_turn_safe_point() {
            let value = load_command(&tx, id)?.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "pending steer disappeared")
            })?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change { value, events });
        }
        let held: Option<Command> = match command.command.verb.as_str() {
            "attach" | "detach" => {
                observer::dispatch(&tx, &command, &agent, now, &mut events)?;
                None
            }
            "launch" => {
                dispatch_launch_tx(
                    &tx,
                    id,
                    &command,
                    &agent,
                    agent_num,
                    command_generation,
                    native_store,
                    now,
                    &mut events,
                )?;
                None
            }
            "resume" => {
                // A Resume commits its generation only with the Owner-rules
                // snapshot current at dispatch; `dispatch_resume` supplies it.
                let owner_rules = resume_owner_rules.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BadState,
                        "a Resume dispatches only through dispatch_resume with its owner-rules snapshot",
                    )
                })?;
                dispatch_resume_tx(
                    &tx,
                    id,
                    &command,
                    &agent,
                    agent_num,
                    command_generation,
                    refreshed_profile_snapshot.as_ref(),
                    owner_rules,
                    now,
                    &mut events,
                )?;
                None
            }
            "worktree.remove" => dispatch_worktree_remove_tx(
                &tx,
                id,
                &command,
                &agent,
                agent_num,
                command_generation,
                now,
                &mut events,
            )?,
            "send" => dispatch_send_tx(
                &tx,
                id,
                &mut command,
                &agent,
                agent_num,
                command_generation,
                now,
                send,
                &mut events,
            )?,
            "stop" => {
                dispatch_stop_tx(
                    &tx,
                    id,
                    &command,
                    &agent,
                    agent_num,
                    command_generation,
                    now,
                    &mut events,
                )?;
                None
            }
            "configure" => dispatch_configure_tx(
                &tx,
                id,
                &command,
                &agent,
                agent_num,
                command_generation,
                now,
                &mut events,
            )?,
            "compact" => {
                if command_generation != agent.generation {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "compact Agent generation changed",
                    ));
                }
                admission::require_idle_compaction(&tx, &agent, agent_num, id)?;
                update_command_state(&tx, id, CommandState::Dispatched, None, None, now)?;
                events.push(insert_daemon_command_event(
                    &tx,
                    now,
                    "command.dispatched",
                    Some(agent_num),
                    Some(agent.generation),
                    id,
                    json!({"command_id": id, "verb": "compact"}),
                )?);
                None
            }
            "inject" => {
                dispatch_inject_tx(
                    &tx,
                    id,
                    &command,
                    &agent,
                    agent_num,
                    command_generation,
                    now,
                    &mut events,
                )?;
                None
            }
            "steer" | "interrupt" | "approve" | "deny" | "answer" => {
                dispatch_control_tx(
                    &tx,
                    id,
                    &command,
                    &agent,
                    agent_num,
                    command_generation,
                    false,
                    now,
                    &mut events,
                )?;
                None
            }
            verb => {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    format!("Store does not dispatch the {verb} verb"),
                ));
            }
        };

        if let Some(value) = held {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change { value, events });
        }
        let command = load_command_record(&tx, id)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "dispatched command disappeared"))?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change {
            value: command.command,
            events,
        })
    }

    /// Dispatch already-known user-event effects in one FULL-WAL commit.
    /// Each id keeps its own outcome: dispatch refusals and effect refusals
    /// settle through the worker's existing paths, while a persistence
    /// failure aborts the whole group like any dispatch failure. Same-id
    /// readback resolves every original id after an unknown COMMIT.
    pub fn dispatch_user_event_group(
        &mut self,
        ids: &[String],
        redact: impl Fn(&mut Value) + Copy,
        now: i64,
    ) -> Vec<GroupedUserEventOutcome> {
        if ids.is_empty() || ids.len() > MAX_DISPATCH_GROUP {
            return ids
                .iter()
                .map(|_| GroupedUserEventOutcome {
                    dispatch: Err(Error::new(
                        ErrorCode::Invalid,
                        "user-event dispatch group exceeds bound",
                    )),
                    effect: None,
                })
                .collect();
        }
        let result = (|| {
            self.ensure_writer_healthy()?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let mut outcomes = Vec::with_capacity(ids.len());
            for id in ids {
                outcomes.push(Self::dispatch_one_user_event_tx(
                    &tx,
                    self.remote_manager_policy.as_deref(),
                    id,
                    redact,
                    now,
                )?);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(outcomes)
        })();
        self.fault_on_persistence_error(&result);
        match result {
            Ok(outcomes) => outcomes,
            Err(error) => ids
                .iter()
                .map(|_| GroupedUserEventOutcome {
                    dispatch: Err(error.clone()),
                    effect: None,
                })
                .collect(),
        }
    }

    /// Dispatch one user-event command with its already-known effect inside
    /// the caller's transaction. Returns the per-item outcome; only a
    /// persistence failure aborts the group. A refused effect keeps its
    /// dispatch, exactly like the single-shot path.
    #[allow(
        clippy::too_many_arguments,
        reason = "Grouped dispatch shares one explicit per-item transaction body."
    )]
    fn dispatch_one_user_event_tx(
        tx: &Transaction<'_>,
        remote_manager_policy: Option<&remote_managers::PolicyLoader>,
        id: &str,
        redact: impl Fn(&mut Value),
        now: i64,
    ) -> Result<GroupedUserEventOutcome> {
        tx.execute_batch("SAVEPOINT dispatch_item")
            .map_err(sql_error!())?;
        // Same head as dispatch_inner's targetless path: gate, remote and
        // assignment checks, then the dispatch transition. Keep in sync
        // with dispatch_inner if that head changes.
        let head = (|| {
            let record = load_dispatchable_tx(tx, id)?;
            if remote_managers::is_remote(&record.command.principal) {
                let remote = command_cause_tx(tx, id)?.and_then(|cause| cause.remote_call);
                remote_managers::check_command(
                    tx,
                    remote_manager_policy,
                    &record.command.principal,
                    &record.command.verb,
                    record.command.target.as_deref(),
                    record.command.generation,
                    remote.as_ref(),
                )?;
            }
            project_assignment::check_dispatch(tx, &record)?;
            if !matches!(
                record.command.verb.as_str(),
                "notify" | "emit" | "attention.emit"
            ) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "user-event dispatch folded a different verb",
                ));
            }
            let mut events = Vec::new();
            let dispatched = targetless::dispatch_tx(tx, id, &record, now, &mut events)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "user-event dispatch refused its own verb",
                    )
                })?;
            Ok((dispatched, events))
        })();
        let (dispatched, events) = match head {
            Ok(ok) => ok,
            Err(error) if error.is_persistence_failure() || error.code == ErrorCode::Busy => {
                return Err(error);
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO dispatch_item")
                    .map_err(sql_error!())?;
                tx.execute_batch("RELEASE dispatch_item")
                    .map_err(sql_error!())?;
                return Ok(GroupedUserEventOutcome {
                    dispatch: Err(error),
                    effect: None,
                });
            }
        };
        tx.execute_batch("SAVEPOINT user_event_effect")
            .map_err(sql_error!())?;
        let effect = match super::lifecycle::prepare_user_event_tx(tx, id)? {
            super::lifecycle::PreparedUserEvent::Rejected(error) => {
                Ok(UserEventDispatch::Rejected(error))
            }
            super::lifecycle::PreparedUserEvent::Failed(error) => Err(error),
            super::lifecycle::PreparedUserEvent::Replay => {
                Ok(UserEventDispatch::Applied(Vec::new()))
            }
            super::lifecycle::PreparedUserEvent::Ready(ready) => {
                super::lifecycle::apply_user_event_tx(tx, id, *ready, redact, now)
            }
        };
        match &effect {
            Ok(_) => {}
            Err(error) if error.is_persistence_failure() || error.code == ErrorCode::Busy => {
                return Err(error.clone());
            }
            Err(_) => {
                tx.execute_batch("ROLLBACK TO user_event_effect")
                    .map_err(sql_error!())?;
            }
        }
        tx.execute_batch("RELEASE user_event_effect")
            .map_err(sql_error!())?;
        tx.execute_batch("RELEASE dispatch_item")
            .map_err(sql_error!())?;
        Ok(GroupedUserEventOutcome {
            dispatch: Ok(Change {
                value: dispatched,
                events,
            }),
            effect: Some(effect),
        })
    }
}

/// Bound grouped user-event dispatch holds near a single dispatch hold:
///
/// each item costs roughly a millisecond of transition and effect body,
/// and unrelated operations must not wait behind a long atomic group.
/// The shared FULL-WAL COMMIT keeps most of its amortization.
pub const MAX_DISPATCH_GROUP: usize = 8;

/// One grouped user-event outcome: the dispatch transition plus the
/// already-known effect outcome, committed together.
pub struct GroupedUserEventOutcome {
    pub dispatch: Result<Change<Command>>,
    pub effect: Option<Result<UserEventDispatch>>,
}

//! Transactional Owner transfer over the current assignment and the existing H1/H2 edits.
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{
    HandoffRequest, HierarchyLimits, PROJECT_MANAGER_DECISIONS_ARG,
    PROJECT_MANAGER_TASK_AUTHORITY_ARG, PROJECT_TRANSFER_METHOD, ProjectAssignment,
    ProjectManagerIdentity, ProjectTransferAction, ProjectTransferBlocker, ProjectTransferOutcome,
    ProjectTransferRequest, ProjectTransferResult, ReparentRequest,
};
use project_assignment::{AssignmentWrite, read_assignment, write_next_assignment};

pub(super) const LAUNCH_ARG: &str = "project_transfer_launch";

struct Intent {
    id: String,
    saved_context: Option<String>,
    launch: Option<String>,
}

fn intent(conn: &Connection, project: &str) -> Result<Option<Intent>> {
    conn.query_row(
        "SELECT intent, saved_context, launch_command
         FROM project_transfers WHERE project=?1",
        [project],
        |row| {
            Ok(Intent {
                id: row.get(0)?,
                saved_context: row.get(1)?,
                launch: row.get(2)?,
            })
        },
    )
    .optional()
    .map_err(sql_error!())
}

/// The open transfer intent of a project, for the organization readback.
pub(super) fn open_intent(conn: &Connection, project: &str) -> Result<Option<String>> {
    Ok(intent(conn, project)?.map(|active| active.id))
}

pub(super) fn require_no_intent(conn: &Connection, project: &str) -> Result<()> {
    if let Some(active) = intent(conn, project)? {
        return Err(Error::new(
            ErrorCode::TransferInProgress,
            format!("finish or cancel project transfer {}", active.id),
        ));
    }
    Ok(())
}

pub(super) fn require_deletable(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    let assigned_or_staged: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM project_assignments WHERE project=?1 AND remote_anchor=?2)
             OR EXISTS(SELECT 1 FROM project_transfers p JOIN project_assignments a ON p.project=a.project
                       LEFT JOIN commands c ON c.id=p.launch_command
                       WHERE p.project=?1 AND (a.manager=?2 OR c.target=?2))",
        params![agent.project, parse_agent_id(&agent.id)?], |row| row.get(0),
    ));
    if assigned_or_staged {
        return Err(Error::new(
            ErrorCode::TransferInProgress,
            "cancel or complete transfer before deleting this manager",
        ));
    }
    Ok(())
}

fn identity(agent: &Agent) -> ProjectManagerIdentity {
    ProjectManagerIdentity::Local {
        agent: agent.id.clone(),
        generation: agent.generation,
    }
}

fn source(conn: &Connection, assignment: &ProjectAssignment) -> Result<Agent> {
    transfer_source(conn, assignment)?.ok_or_else(|| {
        Error::new(
            ErrorCode::BadState,
            "transfer launch requires a retained native team",
        )
    })
}

fn transfer_source(conn: &Connection, assignment: &ProjectAssignment) -> Result<Option<Agent>> {
    let current = match &assignment.manager {
        Some(ProjectManagerIdentity::Local { agent, generation }) => {
            exact_agent(conn, agent, *generation)?
        }
        Some(ProjectManagerIdentity::Remote { .. }) => {
            let Some((anchor, generation)) =
                remote_managers::team_anchor(conn, &assignment.project)?
            else {
                return Ok(None);
            };
            exact_agent(conn, &format_agent_id(anchor), generation)?
        }
        None => {
            return Err(Error::new(
                ErrorCode::BadState,
                "project requires a current manager",
            ));
        }
    };
    if current.parent.is_some()
        || current.root != current.id
        || current.project != assignment.project
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "the assigned manager is no longer the project root",
        ));
    }
    Ok(Some(current))
}

fn exact_agent(conn: &Connection, id: &str, generation: i64) -> Result<Agent> {
    let agent = load_agent_by_num(conn, parse_agent_id(id)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "transfer manager was not found"))?;
    if agent.generation != generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "transfer manager generation changed",
        ));
    }
    Ok(agent)
}

fn required_intent(conn: &Connection, project: &str, id: &str) -> Result<Intent> {
    intent(conn, project)?
        .filter(|current| current.id == id)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::StaleAssignment,
                "transfer intent is no longer current",
            )
        })
}

fn current_assignment(
    conn: &Connection,
    request: &ProjectTransferRequest,
) -> Result<ProjectAssignment> {
    let assignment = read_assignment(conn, &request.project)?;
    if assignment.revision != request.expected_revision {
        return Err(Error::new(
            ErrorCode::StaleAssignment,
            "project assignment revision changed",
        ));
    }
    Ok(assignment)
}

impl Store {
    pub fn replay_project_transfer(
        &self,
        request: &ProjectTransferRequest,
        now: i64,
    ) -> Result<Option<ProjectTransferResult>> {
        self.ensure_committed_reads()?;
        AssignmentWrite::new(&request.id, PROJECT_TRANSFER_METHOD, "owner", request, now)?
            .replay(&self.connection)
    }

    pub fn project_transfer_launch_source(
        &self,
        request: &ProjectTransferRequest,
        intent_id: &str,
    ) -> Result<Agent> {
        self.ensure_committed_reads()?;
        required_intent(&self.connection, &request.project, intent_id)?;
        source(
            &self.connection,
            &current_assignment(&self.connection, request)?,
        )
    }

    pub fn project_transfer(
        &mut self,
        request: &ProjectTransferRequest,
        launch: Option<Result<CommandSubmission>>,
        policy: &core::SecretPolicy,
        mail_limits: core::api::MailLimits,
        owner_process: Option<&OwnerProcess>,
        now: i64,
    ) -> Result<Change<ProjectTransferResult>> {
        request.validate()?;
        let payload = serde_json::to_value(request).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "cannot encode project transfer request",
            )
        })?;
        let write =
            AssignmentWrite::new(&request.id, PROJECT_TRANSFER_METHOD, "owner", request, now)?;
        let limits = self.hierarchy_limits;
        let remote_manager_policy = self.remote_manager_policy.clone();
        self.change_project_assignment(write, |tx| {
            if policy.contains_payload_secret(&payload) {
                return Err(Error::new(ErrorCode::SecretInPayload, "project transfer contains a known credential"));
            }
            let assignment = current_assignment(tx, request)?;
            let source_identity = assignment.manager.clone().ok_or_else(|| Error::new(ErrorCode::BadState, "project requires a current manager"))?;
            let mut value = ProjectTransferResult {
                id: request.id.clone(),
                intent: request.id.clone(),
                outcome: ProjectTransferOutcome::Blocked,
                assignment,
                source: source_identity,
                destination: None,
                launch_command: None,
                blockers: Vec::new(),
                saved_context: None,
                moved: Vec::new(),
                claims: Vec::new(),
                goal_revision: None,
                handoff: None,
            };
            let mut events = Vec::new();
            match &request.action {
                ProjectTransferAction::Begin { saved_context } => {
                    let from = transfer_source(tx, &value.assignment)?;
                    require_no_intent(tx, &request.project)?;
                    if saved_context.is_some()
                        && matches!(value.source, ProjectManagerIdentity::Local { .. })
                        && from.as_ref().is_some_and(Agent::is_terminal)
                    {
                        return Err(Error::new(ErrorCode::BadState, "record the continuation before stopping the source"));
                    }
                    db!(tx.execute(
                        "INSERT INTO project_transfers(project,intent,saved_context) VALUES (?1,?2,?3)",
                        params![request.project, request.id, saved_context],
                    ));
                    value.assignment = read_assignment(tx, &request.project)?;
                    value.saved_context = saved_context.clone();
                    value.outcome = ProjectTransferOutcome::Draining;
                    if let Some(from) = from {
                        value.blockers = blockers(tx, &from, None, limits.max_selector_targets)?;
                    }
                    append_remote_blocker(tx, &mut value)?;
                }
                ProjectTransferAction::Cancel { intent } => {
                    let transfer = required_intent(tx, &request.project, intent)?;
                    value.intent = transfer.id;
                    value.launch_command = transfer.launch;
                    if let Some(launch) = replacement_occupies_workspace(tx, value.launch_command.as_deref())? {
                        value.blockers.push(blocker("replacement_custody_open", Some(launch.id)));
                    } else {
                        delete_intent(tx, &request.project)?;
                        value.assignment = read_assignment(tx, &request.project)?;
                        value.outcome = ProjectTransferOutcome::Cancelled;
                    }
                }
                ProjectTransferAction::Launch { intent, profile, task_authority, read_decisions } => {
                    if *task_authority && !matches!(&value.source, ProjectManagerIdentity::Local { .. }) {
                        return Err(Error::new(ErrorCode::NotAllowed, "Task delegation requires a local manager transfer"));
                    }
                    let from = source(tx, &value.assignment)?;
                    let transfer = required_intent(tx, &request.project, intent)?;
                    value.intent = transfer.id.clone();
                    stage_launch(tx, limits, &from, &transfer, (profile, *task_authority, *read_decisions), launch, now, &mut value, &mut events)?;
                }
                ProjectTransferAction::Commit { intent, destination, task_command, commands } => {
                    let from = transfer_source(tx, &value.assignment)?;
                    let transfer = required_intent(tx, &request.project, intent)?;
                    value.intent = transfer.id;
                    value.launch_command = transfer.launch;
                    value.destination = Some(destination.clone());
                    value.saved_context = transfer.saved_context;
                    if value.source == *destination {
                        return Err(Error::new(ErrorCode::Invalid, "transfer requires a different manager"));
                    }
                    append_remote_blocker(tx, &mut value)?;
                    if let ProjectManagerIdentity::Remote { instance, grant_revision } = destination {
                        let grant = remote_managers::configured_grant(remote_manager_policy.as_deref(), instance, *grant_revision, &request.project)?;
                        if value.saved_context.is_some() || task_command.is_some() || !commands.is_empty() {
                            return Err(Error::new(ErrorCode::Invalid, "remote destination has no native handoff recipient"));
                        }
                        finish_remote_transfer(tx, from.as_ref(), &grant, &mut value, limits, now, &mut events)?;
                        annotate_owner_events(tx, &mut events, owner_process)?;
                        return Ok((value, events));
                    }
                    let ProjectManagerIdentity::Local { agent, generation } = destination else { unreachable!() };
                    let to = exact_agent(tx, agent, *generation)?;
                    let Some(from) = from else {
                        if task_command.is_some() || !commands.is_empty() {
                            return Err(Error::new(ErrorCode::Invalid, "native delivery requires a retained native source"));
                        }
                        finish_anchorless_transfer(tx, &to, &mut value, now, &mut events)?;
                        annotate_owner_events(tx, &mut events, owner_process)?;
                        return Ok((value, events));
                    };
                    require_destination(tx, &from, &to)?;
                    value.blockers.extend(blockers(tx, &from, Some(&to), limits.max_selector_targets)?);
                    if let Some(launch) = replacement_occupies_workspace(tx, value.launch_command.as_deref())?
                        && (launch.state != CommandState::Applied || launch.target.as_deref() != Some(&to.id))
                    {
                        value.blockers.push(blocker("replacement_custody_open", Some(launch.id)));
                    }
                    if value.blockers.is_empty() {
                        db!(tx.execute_batch("SAVEPOINT project_transfer_commit"));
                        let mut committed = value.clone();
                        let attempt = (|| {
                            let mut events = commit_transfer(tx, &from, &to, &mut committed, limits, policy, mail_limits, now)?;
                            if committed.saved_context.is_some() || task_command.is_some() || !commands.is_empty() {
                                let handoff = handoff::handoff_tx(
                                    tx,
                                    "owner",
                                    &HandoffRequest {
                                        id: ulid::Ulid::generate().to_string(),
                                        from: from.id,
                                        from_generation: from.generation,
                                        to: to.id,
                                        to_generation: to.generation,
                                        task_command: task_command.clone().unwrap_or_default(),
                                        commands: commands.clone(),
                                    },
                                    policy,
                                    now,
                                    limits,
                                    handoff::HandoffInput::ProjectTransfer {
                                        saved_context: committed.saved_context.as_deref(),
                                        read_decisions: committed.assignment.decision_registration_revision.is_some(),
                                    },
                                )?;
                                events.extend(handoff.events);
                                committed.handoff = Some(handoff.value);
                            }
                            Ok::<_, Error>(events)
                        })();
                        match attempt {
                            Ok(committed_events) => {
                                db!(tx.execute_batch("RELEASE project_transfer_commit"));
                                value = committed;
                                events = committed_events;
                                value.outcome = ProjectTransferOutcome::Transferred;
                            }
                            Err(error) if matches!(error.code.as_str(), "busy" | "bad_state" | "claim_limit" | "fanout_limit") => {
                                db!(tx.execute_batch("ROLLBACK TO project_transfer_commit; RELEASE project_transfer_commit"));
                                value.blockers.push(blocker(error.code.as_str(), None));
                            }
                            Err(error) if matches!(error.code.as_str(), "capacity_unavailable" | "mailbox_full" | "project_transfer_child_cleanup_blocked") => {
                                db!(tx.execute_batch("ROLLBACK TO project_transfer_commit; RELEASE project_transfer_commit"));
                                value.blockers.push(blocker(error.code.as_str(), Some(*error.message)));
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
            }
            annotate_owner_events(tx, &mut events, owner_process)?;
            Ok((value, events))
        })
    }
}

fn delete_intent(tx: &Transaction<'_>, project: &str) -> Result<()> {
    db!(tx.execute("DELETE FROM project_transfers WHERE project=?1", [project]));
    Ok(())
}

fn append_remote_blocker(tx: &Transaction<'_>, value: &mut ProjectTransferResult) -> Result<()> {
    let ProjectManagerIdentity::Remote {
        instance,
        grant_revision,
    } = &value.source
    else {
        return Ok(());
    };
    let command: Option<(String, String)> = tx
        .query_row(
            "SELECT id,state FROM commands WHERE principal=?1 AND state IN ('dispatched','unknown')
         ORDER BY created_at,id LIMIT 1",
            [format!("remote:{instance}:{grant_revision}")],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    if let Some((id, state)) = command {
        value.blockers.push(blocker(
            if state == "unknown" {
                "unknown_effect"
            } else {
                "effect_in_flight"
            },
            Some(id),
        ));
    }
    Ok(())
}

fn finish_remote_transfer(
    tx: &Transaction<'_>,
    from: Option<&Agent>,
    grant: &core::RemoteManagerGrant,
    value: &mut ProjectTransferResult,
    limits: HierarchyLimits,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if let Some(launch) = replacement_occupies_workspace(tx, value.launch_command.as_deref())? {
        value
            .blockers
            .push(blocker("replacement_custody_open", Some(launch.id)));
    }
    let anchor = if let Some(from) = from {
        value
            .blockers
            .extend(blockers(tx, from, None, limits.max_selector_targets)?);
        if !source_custody_closed(tx, from)?
            && !value
                .blockers
                .iter()
                .any(|item| item.code == "source_custody_open")
        {
            value
                .blockers
                .push(blocker("source_custody_open", Some(from.id.clone())));
        }
        Some((parse_agent_id(&from.id)?, from.generation))
    } else {
        None
    };
    if !value.blockers.is_empty() {
        return Ok(());
    }
    if let Some((agent, generation)) = anchor {
        events.extend(capacity::release_owned_exit_event_tx(
            tx,
            agent,
            generation,
            "project_transfer",
            now,
        )?);
    }
    remote_managers::write_remote_assignment(tx, &value.assignment, grant, anchor)?;
    finish_remote_endpoint(tx, value, now, events)
}

fn finish_anchorless_transfer(
    tx: &Transaction<'_>,
    to: &Agent,
    value: &mut ProjectTransferResult,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let project = &value.assignment.project;
    let registration = projects::project_registration_tx(tx, project)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "project registration was not found"))?;
    if to.project != *project
        || to.root != to.id
        || to.parent.is_some()
        || to.observe_only
        || to.chat
        || to.archived
        || !registration.profiles.contains(&to.profile)
        || value.saved_context.is_some()
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "transfer requires an eligible native root in the registered project without native handoff input",
        ));
    }
    let num = parse_agent_id(&to.id)?;
    if to.state != AgentState::Idle
        || to.active_turn.is_some()
        || !send_gate_open(tx, num, to.generation)?
    {
        value
            .blockers
            .push(blocker("manager_not_quiescent", Some(to.id.clone())));
    }
    if !organization::retained_root_writers(tx, project, Some(num), 1)?.is_empty() {
        value.blockers.push(blocker("legacy_project_writers", None));
    }
    if !value.blockers.is_empty() {
        return Ok(());
    }
    capacity::require_reservation_tx(tx, num, to.generation)?;
    let workspace = workspace::load_workspace(tx, num)?;
    if let Some(workspace) = &workspace
        && (workspace.phase != core::WorkspacePhase::Ready
            || workspace.target_generation != to.generation
            || to.workspace.as_deref() != Some(workspace.worktree_path.as_str())
            || core::workspace_path_key(&workspace.repo_common_dir)
                != core::workspace_path_key(&registration.repo_common_dir))
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "retained manager worktree is not ready in the registered repository",
        ));
    }
    write_next_assignment(tx, &value.assignment, Some((num, to.generation)), None)?;
    if let Some(workspace) = workspace {
        project_assignment::bind_manager_workspace(tx, project, &workspace.worktree_path, false)?;
    }
    finish_remote_endpoint(tx, value, now, events)
}

fn finish_remote_endpoint(
    tx: &Transaction<'_>,
    value: &mut ProjectTransferResult,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    delete_intent(tx, &value.assignment.project)?;
    value.assignment = read_assignment(tx, &value.assignment.project)?;
    value.outcome = ProjectTransferOutcome::Transferred;
    events.push(insert_daemon_event(
        tx,
        now,
        "project.transferred",
        "coordination",
        None,
        None,
        json!({"id": value.id, "project": value.assignment.project, "epoch": value.assignment.epoch,
            "source": value.source, "destination": value.destination}),
    )?);
    Ok(())
}

fn blocker(code: &str, subject: Option<String>) -> ProjectTransferBlocker {
    ProjectTransferBlocker {
        code: code.to_owned(),
        subject,
    }
}

fn source_custody_closed(conn: &Connection, from: &Agent) -> Result<bool> {
    // Unix live releases explicitly allow escaped descendants. Swarm cannot
    // transfer a writable workspace using that process closure as proof.
    if !cfg!(windows) || !from.is_terminal() {
        return Ok(false);
    }
    let num = parse_agent_id(&from.id)?;
    let outstanding: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM processes
           WHERE state <> 'exited' AND (owner GLOB ?1 OR owner GLOB ?2))",
        params![
            format!("agent:{}#*", from.id),
            format!("workspace:{}#*", from.id)
        ],
        |row| row.get(0),
    ));
    Ok(!outstanding && capacity::has_owned_exit_and_reader_drain_tx(conn, num, from.generation)?)
}

fn blockers(
    tx: &Transaction<'_>,
    from: &Agent,
    to: Option<&Agent>,
    limit: i64,
) -> Result<Vec<ProjectTransferBlocker>> {
    let mut found = Vec::new();
    let from_num = parse_agent_id(&from.id)?;
    let to_num = to.map(|a| parse_agent_id(&a.id)).transpose()?;
    for agent in std::iter::once(from).chain(to) {
        let is_source = agent.id == from.id;
        let num = parse_agent_id(&agent.id)?;
        if (!is_source || !agent.is_terminal()) && agent.state != AgentState::Idle
            || agent.active_turn.is_some()
        {
            found.push(blocker("manager_not_quiescent", Some(agent.id.clone())));
        }
        if agent.state == AgentState::Unknown || has_unknown_gate(tx, num)? {
            found.push(blocker("unknown_effect", Some(agent.id.clone())));
        }
        if !agent.is_terminal() && !send_gate_open(tx, num, agent.generation)? {
            found.push(blocker("send_gate_closed", Some(agent.id.clone())));
        }
    }
    if from.workspace.is_some() && !source_custody_closed(tx, from)? {
        found.push(blocker("source_custody_open", Some(from.id.clone())));
    }
    let managers = params![from_num, to_num, limit.saturating_add(1)];
    let mut approvals = tx
        .prepare(
            "SELECT request_id FROM pending_requests
         WHERE state='pending' AND agent IN (?1,?2) ORDER BY agent,generation,request_id LIMIT ?3",
        )
        .map_err(sql_error!())?;
    read_blockers(&mut found, &mut approvals, managers, limit, |id| {
        blocker("pending_approval", Some(id))
    })?;

    let mut commands = tx.prepare(
        "SELECT c.id, c.state FROM commands c LEFT JOIN agents a ON a.id=c.target
         WHERE c.state IN ('accepted','queued','dispatched','unknown') AND (
            (c.target IN (?1,?2) AND c.verb NOT IN ('mail.send','attention.emit'))
            OR (c.principal GLOB ?3 AND NOT (
                c.state='dispatched' AND c.verb='send' AND a.root=?1 AND a.id<>?1
                AND c.generation=a.generation AND c.turn_id IS NOT NULL AND c.turn_id=a.active_turn))
            OR (c.state IN ('accepted','queued','unknown')
                AND (a.root IN (?1,?2) OR EXISTS (
                  SELECT 1 FROM json_each(c.assignment_binding) b
                  WHERE json_extract(b.value,'$.project')=?4)))
         ) AND NOT (
             c.target=?1 AND c.generation<=a.generation AND c.verb='send' AND c.turn_id IS NULL
             AND c.state IN ('accepted','queued')
             AND EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=c.id AND d.sealed=1)
         ) ORDER BY c.created_at,c.id LIMIT ?5",
    ).map_err(sql_error!())?;
    let rows = commands
        .query_map(
            params![
                from_num,
                to_num,
                format!("agent:{}:*", from.id),
                from.project,
                limit.saturating_add(1)
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .map_err(sql_error!())?;
    for (i, row) in rows.enumerate() {
        let (id, state) = row.map_err(sql_error!())?;
        if i as i64 == limit {
            found.push(blocker("fanout_limit", None));
            break;
        }
        let code = match state.as_str() {
            "unknown" => "unknown_effect",
            "dispatched" => "effect_in_flight",
            _ => "queued_command",
        };
        found.push(blocker(code, Some(id)));
    }

    Ok(found)
}

fn read_blockers(
    found: &mut Vec<ProjectTransferBlocker>,
    statement: &mut rusqlite::Statement<'_>,
    params: &[&dyn rusqlite::ToSql],
    limit: i64,
    make_blocker: impl Fn(String) -> ProjectTransferBlocker,
) -> Result<()> {
    let rows = statement
        .query_map(params, |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    for (i, row) in rows.enumerate() {
        let subject = row.map_err(sql_error!())?;
        if i as i64 == limit {
            found.push(blocker("fanout_limit", None));
            break;
        }
        found.push(make_blocker(subject));
    }
    Ok(())
}

fn require_destination(conn: &Connection, from: &Agent, to: &Agent) -> Result<()> {
    let registration = projects::project_registration_tx(conn, &from.project)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "project registration was not found"))?;
    if to.id == from.id
        || to.project != from.project
        || to.project_scope() != from.project_scope()
        || to.workspace != from.workspace
        || to.parent.is_some()
        || to.root != to.id
        || to.chat
        || to.observe_only
        || !to.own_identity
        || to.archived
        || !registration.profiles.contains(&to.profile)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "destination requires an approved root in the same project and workspace",
        ));
    }
    Ok(())
}

fn replacement_occupies_workspace(conn: &Connection, id: Option<&str>) -> Result<Option<Command>> {
    let Some(id) = id else { return Ok(None) };
    let launch = load_command(conn, id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "transfer launch was not retained",
        )
    })?;
    if matches!(
        launch.state,
        CommandState::Accepted
            | CommandState::Queued
            | CommandState::Dispatched
            | CommandState::Unknown
    ) {
        return Ok(Some(launch));
    }
    let target = launch.target.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "replacement launch has no target",
        )
    })?;
    let Some(agent) = load_agent_by_num(conn, parse_agent_id(target)?)? else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "replacement Agent was removed",
        ));
    };
    if agent.generation == 0 || source_custody_closed(conn, &agent)? {
        return Ok(None);
    }
    Ok(Some(launch))
}

fn transfer_task_launch_matches(command: &Command, intent: &str, to: &Agent) -> bool {
    command.state == CommandState::Applied
        && command.principal == "owner"
        && command.verb == "launch"
        && command.target.as_deref() == Some(to.id.as_str())
        && command.generation == Some(to.generation)
        && command.args[LAUNCH_ARG].as_str() == Some(intent)
        && command.args["registered_project"].as_str() == Some(to.project.as_str())
        && command.args[PROJECT_MANAGER_TASK_AUTHORITY_ARG].as_bool() == Some(true)
}

#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn stage_launch(
    tx: &Transaction<'_>,
    limits: HierarchyLimits,
    from: &Agent,
    transfer: &Intent,
    (profile, task_authority, read_decisions): (&str, bool, bool),
    launch: Option<Result<CommandSubmission>>,
    now: i64,
    value: &mut ProjectTransferResult,
    events: &mut Vec<Event>,
) -> Result<()> {
    let registration = projects::project_registration_tx(tx, &from.project)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "project registration was not found"))?;
    if !registration
        .profiles
        .iter()
        .any(|allowed| allowed == profile)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "replacement profile is outside project policy",
        ));
    }
    value.launch_command = transfer.launch.clone();
    // A grant is never attached to an idle manager that happens to match the
    // profile. Only this transfer's actual Owner-provisioned successor qualifies.
    if task_authority
        && let Some(launch_id) = transfer.launch.as_deref()
        && let Some(command) = load_command(tx, launch_id)?
        && let Some(target) = command.target.as_deref()
        && let Some(candidate) = load_agent_by_num(tx, parse_agent_id(target)?)?
        && transfer_task_launch_matches(&command, &transfer.id, &candidate)
        && command
            .args
            .get(PROJECT_MANAGER_DECISIONS_ARG)
            .and_then(Value::as_i64)
            == read_decisions.then_some(registration.revision)
        && candidate.profile == profile
    {
        match require_destination(tx, from, &candidate)
            .and_then(|()| handoff::quiescent(tx, &candidate, true))
        {
            Ok(()) => {
                value.destination = Some(identity(&candidate));
                value.outcome = ProjectTransferOutcome::DestinationReady;
                return Ok(());
            }
            Err(error) if matches!(error.code.as_str(), "busy" | "not_allowed") => {}
            Err(error) => return Err(error),
        }
    }
    let mut candidates = tx
        .prepare(
            "SELECT id FROM agents WHERE project=?1 AND workspace IS ?2 AND profile=?3
           AND id<>?4 AND parent IS NULL AND state='idle' ORDER BY id LIMIT ?5",
        )
        .map_err(sql_error!())?;
    let candidates = candidates
        .query_map(
            params![
                from.project,
                from.workspace,
                profile,
                parse_agent_id(&from.id)?,
                limits.max_selector_targets.saturating_add(1)
            ],
            |row| row.get::<_, i64>(0),
        )
        .map_err(sql_error!())?;

    for (i, candidate) in candidates.enumerate() {
        let id = candidate.map_err(sql_error!())?;
        if i as i64 == limits.max_selector_targets {
            value.blockers.push(blocker("fanout_limit", None));
            return Ok(());
        }
        let Some(candidate) = load_agent_by_num(tx, id)? else {
            continue;
        };
        match require_destination(tx, from, &candidate)
            .and_then(|()| handoff::quiescent(tx, &candidate, true))
        {
            Ok(()) if task_authority => {
                // The workspace already has a viable manager. Do not grant
                // rights to it or provision another writer over that checkout.
                value.blockers.push(blocker(
                    "task_authority_requires_owner_staged_successor",
                    Some(candidate.id),
                ));
                return Ok(());
            }
            Ok(()) => {
                value.destination = Some(identity(&candidate));
                value.outcome = ProjectTransferOutcome::DestinationReady;
                return Ok(());
            }
            Err(error) if matches!(error.code.as_str(), "busy" | "not_allowed") => {}
            Err(error) => return Err(error),
        }
    }
    if let Some(launch) = replacement_occupies_workspace(tx, transfer.launch.as_deref())? {
        value
            .blockers
            .push(blocker("replacement_custody_open", Some(launch.id)));
        return Ok(());
    }
    value.blockers = blockers(tx, from, None, limits.max_selector_targets)?;
    if from.workspace.is_none() && !source_custody_closed(tx, from)? {
        value
            .blockers
            .push(blocker("source_custody_open", Some(from.id.clone())));
    }
    if transfer.saved_context.is_none()
        || !registration.actions.iter().any(|action| action == "launch")
    {
        value.blockers.push(blocker(
            "replacement_requires_saved_context_and_policy",
            None,
        ));
    }
    if !value.blockers.is_empty() {
        return Ok(());
    }
    let mut submission = launch.ok_or_else(|| {
        Error::new(
            ErrorCode::Internal,
            "missing replacement launch preparation",
        )
    })??;
    let launch = &mut submission.request;
    if launch.verb != "launch"
        || launch.args["profile"].as_str() != Some(profile)
        || launch.args["workspace"].as_str() != from.workspace.as_deref()
        || launch.args["project"].as_str() != Some(from.project_scope())
    {
        return Err(Error::new(
            ErrorCode::StaleAssignment,
            "replacement preparation differs from the source workspace",
        ));
    }
    let harness = required_string(&launch.args, "harness")?;
    let snapshot = &launch.args["profile_snapshot"];
    let mut candidate = Agent::new("a1", &from.project, harness, profile, now);
    candidate.profile_snapshot = snapshot.clone();
    if provider_holds::profile_held(tx, &candidate)? {
        value
            .blockers
            .push(blocker("provider_hold", Some(profile.into())));
        return Ok(());
    }
    launch.args["registered_project"] = json!(from.project);
    launch.args[LAUNCH_ARG] = json!(transfer.id);
    if task_authority {
        launch.args[PROJECT_MANAGER_TASK_AUTHORITY_ARG] = json!(true);
    } else if let Some(args) = launch.args.as_object_mut() {
        args.remove(PROJECT_MANAGER_TASK_AUTHORITY_ARG);
    }
    // A staged successor cannot read or send yet. Commit delivers the
    // instruction in the existing handoff to this exact manager.
    if read_decisions {
        launch.args[PROJECT_MANAGER_DECISIONS_ARG] = json!(registration.revision);
    }
    // The source custody check above proves this generation can release its
    // reservation. Keep that release even if another holder blocks the launch.
    events.extend(capacity::release_owned_exit_event_tx(
        tx,
        parse_agent_id(&from.id)?,
        from.generation,
        "project_transfer",
        now,
    )?);
    db!(tx.execute_batch("SAVEPOINT project_transfer_launch"));
    db!(tx.execute(
        "UPDATE project_transfers SET launch_command=?1 WHERE project=?2",
        params![launch.id, from.project],
    ));
    let admission = match admission::submit_tx(tx, "owner", submission, None, now, limits) {
        Ok(admission) => admission,
        Err(error) if error.code == ErrorCode::CapacityUnavailable => {
            db!(tx.execute_batch(
                "ROLLBACK TO project_transfer_launch; RELEASE project_transfer_launch"
            ));
            value.outcome = ProjectTransferOutcome::WaitingCapacity;
            value
                .blockers
                .push(blocker(error.code.as_str(), Some(*error.message)));
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    db!(tx.execute_batch("RELEASE project_transfer_launch"));
    events.extend(admission.events);
    value.launch_command = Some(admission.command.id);
    value.outcome = ProjectTransferOutcome::LaunchAdmitted;
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn commit_transfer(
    tx: &Transaction<'_>,
    from: &Agent,
    to: &Agent,
    value: &mut ProjectTransferResult,
    limits: HierarchyLimits,
    policy: &core::SecretPolicy,
    mail_limits: core::api::MailLimits,
    now: i64,
) -> Result<Vec<Event>> {
    if value.assignment.workspace.is_some() && value.assignment.workspace != from.workspace {
        return Err(Error::new(
            ErrorCode::StaleAssignment,
            "the source no longer matches its workspace binding",
        ));
    }
    let delegated_start = if let Some(id) = value.launch_command.as_deref() {
        let launch = load_command(tx, id)?.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "transfer launch was not retained",
            )
        })?;
        if launch.args[PROJECT_MANAGER_TASK_AUTHORITY_ARG].as_bool() == Some(true) {
            if !matches!(&value.source, ProjectManagerIdentity::Local { .. })
                || !transfer_task_launch_matches(&launch, &value.intent, to)
            {
                return Err(Error::new(
                    ErrorCode::StaleAssignment,
                    "Task delegation requires the exact applied Owner transfer launch",
                ));
            }
            if let Some(revision) = launch.args.get(PROJECT_MANAGER_DECISIONS_ARG)
                && projects::project_registration_tx(tx, &to.project)?
                    .is_none_or(|project| revision.as_i64() != Some(project.revision))
            {
                return Err(Error::new(
                    ErrorCode::StaleAssignment,
                    "The decision registration changed after staging the manager",
                ));
            }
            Some(launch.id)
        } else {
            None
        }
    } else {
        None
    };
    // H1 edits current membership only. No native identity or generation is rewritten.
    let moved = reparent::reparent_tx(
        tx,
        &ReparentRequest {
            id: value.id.clone(),
            agent: None,
            children_of: Some(from.id.clone()),
            expected_generation: from.generation,
            parent: to.id.clone(),
            parent_generation: to.generation,
        },
        limits,
        now,
        true,
    )?;
    for member in &moved.value.moved {
        let member = exact_agent(tx, &member.agent, member.generation)?;
        if member.project != from.project {
            return Err(Error::new(
                ErrorCode::BadState,
                "a retained worker belongs to a different registered project",
            ));
        }
    }
    let mut events = moved.events;
    events.extend(super::restart_queue::retire_sealed(
        tx,
        parse_agent_id(&from.id)?,
        from.generation,
        None,
        "restart_agent_handed_off",
        now,
    )?);
    let to_num = parse_agent_id(&to.id)?;
    capacity::require_reservation_tx(tx, to_num, to.generation)?;
    if source_custody_closed(tx, from)? {
        let source_num = parse_agent_id(&from.id)?;
        events.extend(capacity::release_owned_exit_event_tx(
            tx,
            source_num,
            from.generation,
            "project_transfer",
            now,
        )?);
    }
    let (claims, _, _) = attribution::transfer_claims_tx(tx, from, to, policy, now, &mut events)?;
    if let Some(path) = &value.assignment.workspace {
        workspace::transfer_workspace_custody(tx, path, from, to, now, &mut events)?;
    }
    write_next_assignment(
        tx,
        &value.assignment,
        Some((to_num, to.generation)),
        delegated_start.as_deref(),
    )?;
    child_cleanup::follow_project_transfer(
        tx,
        from,
        to,
        &moved.value.moved,
        mail_limits,
        now,
        &mut events,
    )?;
    delete_intent(tx, &from.project)?;
    let assignment = read_assignment(tx, &from.project)?;
    events.push(insert_daemon_event(
        tx, now, "project.transferred", "coordination", Some(parse_agent_id(&to.id)?), Some(to.generation),
        json!({"id": value.id, "project": from.project, "epoch": assignment.epoch, "source": from.id}),
    )?);
    value.assignment = assignment;
    value.moved = moved.value.moved;
    value.claims = claims;
    value.goal_revision = None;
    Ok(events)
}

/// Owner recovery remains available during drain. All other commands addressed
/// to A, and new Agent operations issued by A, stop at the assignment fence.
pub(super) fn fence(
    conn: &Connection,
    principal: &str,
    verb: &str,
    caller: Option<&Agent>,
    target: Option<&Agent>,
) -> Result<()> {
    if let Some(caller) = caller
        && intent(conn, &caller.project)?.is_some()
        && read_assignment(conn, &caller.project)?.manager == Some(identity(caller))
    {
        return Err(Error::new(
            ErrorCode::TransferInProgress,
            "project manager is draining for transfer",
        ));
    }
    if let Some(target) = target
        && !matches!(
            (principal, verb),
            (
                "owner",
                "stop" | "interrupt" | "approve" | "deny" | "answer"
            )
        )
        && intent(conn, &target.project)?.is_some()
        && read_assignment(conn, &target.project)?.manager == Some(identity(target))
    {
        return Err(Error::new(
            ErrorCode::TransferInProgress,
            "project manager is draining for transfer",
        ));
    }
    Ok(())
}

pub(super) fn successor_launch(
    conn: &Connection,
    principal: &str,
    verb: &str,
    id: &str,
    args: &Value,
    target: &Agent,
) -> Result<bool> {
    let Some(intent_id) = args.get(LAUNCH_ARG).and_then(Value::as_str) else {
        return Ok(false);
    };
    if principal != "owner" || verb != "launch" || target.parent.is_some() || target.chat {
        return Ok(false);
    }
    let transfer = required_intent(conn, &target.project, intent_id)?;
    let assignment = read_assignment(conn, &target.project)?;
    let from = source(conn, &assignment)?;
    let registration = projects::project_registration_tx(conn, &target.project)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "project registration was not found"))?;
    Ok(transfer.saved_context.is_some()
        && transfer.launch.as_deref() == Some(id)
        && registration.actions.iter().any(|action| action == "launch")
        && registration.profiles.contains(&target.profile)
        && from.workspace == target.workspace
        && from.project_scope() == target.project_scope()
        && source_custody_closed(conn, &from)?)
}

#[test]
fn local_transfer_binds_only_the_exact_owner_staged_task_grant() {
    use crate::ProjectRegistrationInput;
    use eliot_core::api::MailLimits;
    crate::store_regression_tests::register_test_harness_metadata();
    let utc = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let now = i64::try_from(utc.as_millis()).unwrap();
    let id = || ulid::Ulid::generate().to_string();
    // `allowed` is the new Task delegation; `moves` is assignment transfer.
    for (flag, share, reregister, principal, state, target, generation, allowed, moves) in [
        (true, false, false, "owner", "applied", 2, 1, true, true),
        (true, true, false, "owner", "applied", 2, 1, true, true),
        (true, true, true, "owner", "applied", 2, 1, false, false),
        (false, false, false, "owner", "applied", 2, 1, false, true),
        (true, false, false, "owner", "unknown", 2, 1, false, false),
        (true, false, false, "owner", "applied", 3, 1, false, false),
        (true, false, false, "owner", "applied", 2, 2, false, false),
        (
            true,
            false,
            false,
            "agent:a1:1",
            "applied",
            2,
            1,
            false,
            false,
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let mut store = Store::open(&root.join("eliot.db")).unwrap();
        let checkout = root.to_string_lossy().into_owned();
        let mut project = ProjectRegistrationInput {
            id: "fixture".into(),
            checkout: checkout.clone(),
            repo_common_dir: checkout,
            git: None,
            profiles: vec!["fixture".into()],
            actions: vec!["launch".into()],
        };
        let registration = store
            .upsert_project_registration("owner", &project, now)
            .unwrap()
            .value
            .0;
        let current = core::api::ProjectOwnerDecisionsCurrent {
            project: None,
            after: None,
        };
        let decision = core::api::ProjectOwnerDecisionEdit {
            id: id(),
            project: registration.id.clone(),
            registration_revision: registration.revision,
            decision_id: id(),
            expected_rev: 0,
            document: "policy.md".into(),
            words: "Owner fixture".into(),
        };
        store
            .edit_project_owner_decision("owner", &decision, &core::SecretPolicy::default(), now)
            .unwrap();
        let tx = store.connection.transaction().unwrap();
        for agent in 1..=3 {
            tx.execute("INSERT INTO agents(id,generation,project,harness,profile,profile_snapshot,
                native_scope,native_ref,state,origin,observe_only,token,parent,root,depth,
                control,created_at,updated_at,chat,project_scope,capacity_generation)
                VALUES (?1,1,'fixture',?2,'fixture','{}','fixture',?3,'idle','native',0,?4,NULL,?1,0,
                'self',?5,?5,0,'fixture',1)", params![agent, core::api::SUPPORTED_HARNESSES[0],
                format!("session-{agent}"), format!("fixture-owned-{agent}"), now]).unwrap();
        }
        let intent = id();
        let old_launch = id();
        let new_launch = id();
        let args = |transfer: Option<&str>, marker: bool| {
            let mut value = json!({"registered_project":"fixture"});
            if let Some(transfer) = transfer {
                value[LAUNCH_ARG] = json!(transfer);
            }
            if marker {
                value[PROJECT_MANAGER_TASK_AUTHORITY_ARG] = json!(true);
            }
            if share {
                value[PROJECT_MANAGER_DECISIONS_ARG] = json!(registration.revision);
            }
            value.to_string()
        };
        for (cmd, who, target, command_generation, status, args) in [
            (&old_launch, "owner", 1, 1, "applied", args(None, true)),
            (
                &new_launch,
                principal,
                target,
                generation,
                state,
                args(Some(&intent), flag),
            ),
        ] {
            tx.execute("INSERT INTO commands(id,principal,method,payload_digest,target,generation,
                verb,args,state,created_at,updated_at,config_revision) VALUES (?1,?2,'command.submit',?3,?4,?5,
                'launch',?6,?7,?8,?8,0)", params![cmd,who,&[0_u8;32][..],target,command_generation,args,status,now]).unwrap();
        }
        tx.execute("INSERT INTO project_assignments(project,manager,manager_generation,epoch,revision,start_command)
            VALUES ('fixture',1,1,1,1,?1)", [&old_launch]).unwrap();
        tx.execute(
            "INSERT INTO project_transfers(project,intent,launch_command) VALUES('fixture',?1,?2)",
            params![intent, new_launch],
        )
        .unwrap();
        tx.commit().unwrap();
        assert_eq!(
            store
                .project_manager_task_project("agent:a1:1")
                .unwrap()
                .as_deref(),
            Some("fixture")
        );
        assert_eq!(
            store.project_manager_task_project("agent:a2:1").unwrap(),
            None
        );
        for who in ["agent:a1:1", "agent:a2:1"] {
            assert!(
                store
                    .current_project_decisions(who, &current)
                    .is_err_and(|e| e.code == ErrorCode::NotAllowed)
            );
        }
        let count_commands = |store: &Store| -> i64 {
            store
                .connection
                .query_row("SELECT COUNT(*) FROM commands", [], |row| row.get(0))
                .unwrap()
        };
        let before = count_commands(&store);
        let stage = ProjectTransferRequest {
            id: id(),
            project: "fixture".into(),
            expected_revision: 1,
            action: ProjectTransferAction::Launch {
                intent: intent.clone(),
                profile: "fixture".into(),
                task_authority: true,
                read_decisions: share,
            },
        };
        // Opt-in can rediscover only the exact staged command's Agent. An
        // unrelated otherwise idle Agent (including a3) cannot be selected.
        let staged = store.project_transfer(
            &stage,
            None,
            &core::SecretPolicy::default(),
            MailLimits::default(),
            None,
            now,
        );
        let expected_stage = flag && principal == "owner" && state == "applied" && generation == 1;
        assert_eq!(
            staged
                .as_ref()
                .is_ok_and(|c| c.value.outcome == ProjectTransferOutcome::DestinationReady),
            expected_stage,
            "{flag} {principal} {state} {target} {generation}: {staged:?}"
        );
        let staged = staged.unwrap().value;
        if expected_stage {
            assert_eq!(
                staged.destination,
                Some(ProjectManagerIdentity::Local {
                    agent: format!("a{target}"),
                    generation: 1,
                })
            );
        } else {
            assert!(staged.destination.is_none());
            assert!(
                staged
                    .blockers
                    .iter()
                    .any(|b| b.code == "task_authority_requires_owner_staged_successor")
            );
        }
        assert_eq!(count_commands(&store), before);
        assert_eq!(
            store.project_manager_task_project("agent:a2:1").unwrap(),
            None
        );
        if reregister {
            project.actions.push("send".into());
            store
                .upsert_project_registration("owner", &project, now)
                .unwrap();
        }
        let request = ProjectTransferRequest {
            id: id(),
            project: "fixture".into(),
            expected_revision: 1,
            action: ProjectTransferAction::Commit {
                intent,
                destination: ProjectManagerIdentity::Local {
                    agent: "a2".into(),
                    generation: 1,
                },
                task_command: None,
                commands: vec![],
            },
        };
        let outcome = store.project_transfer(
            &request,
            None,
            &core::SecretPolicy::default(),
            MailLimits::default(),
            None,
            now,
        );
        if reregister {
            assert!(
                outcome
                    .as_ref()
                    .is_err_and(|e| e.code == ErrorCode::StaleAssignment)
            );
        }
        assert_eq!(
            outcome
                .as_ref()
                .is_ok_and(|c| c.value.outcome == ProjectTransferOutcome::Transferred),
            moves,
            "{flag} {principal} {state} {target} {generation}: {outcome:?}"
        );
        let assignment = store.project_assignment("owner", "fixture").unwrap();
        assert_eq!(assignment.revision, if moves { 2 } else { 1 });
        assert_eq!(
            assignment.start_command_id.as_deref(),
            if allowed {
                Some(new_launch.as_str())
            } else if moves {
                None
            } else {
                Some(old_launch.as_str())
            }
        );
        assert_eq!(
            store
                .project_manager_task_project("agent:a2:1")
                .unwrap()
                .as_deref(),
            allowed.then_some("fixture")
        );
        assert_eq!(
            store
                .project_manager_task_project("agent:a1:1")
                .unwrap()
                .as_deref(),
            (!moves).then_some("fixture")
        );
        let decisions = store.current_project_decisions("agent:a2:1", &current);
        if share && moves {
            let page = decisions.unwrap();
            assert_eq!(page.decisions[0].words, decision.words);
            assert!(
                store
                    .project_owner_decision_at("agent:a2:1", "fixture", &decision.decision_id, 1)
                    .is_err()
            );
            let other = core::api::ProjectOwnerDecisionsCurrent {
                project: Some("other".into()),
                after: None,
            };
            assert!(
                store
                    .current_project_decisions("agent:a2:1", &other)
                    .is_err()
            );
            assert!(
                store
                    .current_project_decisions("agent:a1:1", &current)
                    .is_err()
            );
            assert!(
                store
                    .current_project_decisions("agent:a2:2", &current)
                    .is_err()
            );
            // Receipts describe the committed fence, including on exact replay.
            let intent = id();
            let begin = ProjectTransferRequest {
                id: intent.clone(),
                project: registration.id.clone(),
                expected_revision: assignment.revision,
                action: ProjectTransferAction::Begin {
                    saved_context: None,
                },
            };
            let cancel = ProjectTransferRequest {
                id: id(),
                action: ProjectTransferAction::Cancel { intent },
                ..begin.clone()
            };
            let transfer = |store: &mut Store, request: &ProjectTransferRequest| {
                store
                    .project_transfer(
                        request,
                        None,
                        &core::SecretPolicy::default(),
                        MailLimits::default(),
                        None,
                        now,
                    )
                    .unwrap()
                    .value
            };
            let draining = transfer(&mut store, &begin);
            assert_eq!(draining.outcome, ProjectTransferOutcome::Draining);
            assert!(draining.assignment.decision_registration_revision.is_none());
            assert_eq!(
                draining.assignment,
                store.project_assignment("owner", "fixture").unwrap()
            );
            let cancelled = transfer(&mut store, &cancel);
            assert_eq!(cancelled.outcome, ProjectTransferOutcome::Cancelled);
            assert_eq!(cancelled.assignment, assignment);
            assert_eq!(transfer(&mut store, &begin), draining);
            assert_eq!(
                store.project_assignment("owner", "fixture").unwrap(),
                assignment
            );
            store
                .release_project_manager(
                    "owner",
                    &core::api::ProjectAssignmentReleaseRequest {
                        id: id(),
                        project: registration.id,
                        expected_epoch: assignment.epoch,
                    },
                    now + 1,
                )
                .unwrap();
            assert!(
                store
                    .current_project_decisions("agent:a2:1", &current)
                    .is_err()
            );
        } else {
            assert!(decisions.is_err_and(|e| e.code == ErrorCode::NotAllowed));
        }
        drop(store);
        temp.close().unwrap();
    }
}

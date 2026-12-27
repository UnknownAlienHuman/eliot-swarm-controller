use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{
    PROJECT_ASSIGNMENT_CLAIM_ACTION, PROJECT_MANAGER_DECISIONS_ARG,
    PROJECT_MANAGER_TASK_AUTHORITY_ARG, PROJECT_MANAGER_TASK_METHODS, ProjectAssignment,
    ProjectAssignmentClaimRequest, ProjectAssignmentLaunchRequest, ProjectAssignmentOutcome,
    ProjectAssignmentReleaseRequest, ProjectAssignmentResult, ProjectAssignmentState,
    ProjectManagerIdentity,
};
use eliot_core::is_start_verb;

const CLAIM: &str = PROJECT_ASSIGNMENT_CLAIM_ACTION;
const LAUNCH: &str = "project.assignment.launch";
const RELEASE: &str = "project.assignment.release";
pub(super) const MANAGER_LAUNCH_ARG: &str = "project_assignment_launch";
pub(super) const READ_DECISIONS: &str = "Before managing this Project, read its current Owner decisions via swarm_read (command project.owner_policy.current, args {}). Without MCP, use the executable in ELIOT_SWARM_CLI with arguments project decision current --json. Follow next_after with after (CLI: --after). Report only decision IDs and revisions or a read error, not the words.";

pub(super) struct RemoteProjectAssignment<'a> {
    pub(super) project: &'a str,
    pub(super) epoch: i64,
    pub(super) revision: i64,
    pub(super) remote_manager: String,
    pub(super) remote_anchor: Option<i64>,
    pub(super) remote_anchor_generation: Option<i64>,
}

pub(super) fn write_remote_project_assignment_tx(
    tx: &Transaction<'_>,
    assignment: RemoteProjectAssignment<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO project_assignments(project,epoch,revision,remote_manager,remote_anchor,remote_anchor_generation)
         VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(project) DO UPDATE SET manager=NULL,manager_generation=NULL,start_command=NULL,
            epoch=excluded.epoch,revision=excluded.revision,remote_manager=excluded.remote_manager,
            remote_anchor=excluded.remote_anchor,remote_anchor_generation=excluded.remote_anchor_generation",
        params![
            assignment.project,
            assignment.epoch,
            assignment.revision,
            assignment.remote_manager,
            assignment.remote_anchor,
            assignment.remote_anchor_generation
        ],
    )
}

pub(super) struct AssignmentWrite<'a> {
    id: &'a str,
    method: &'static str,
    principal: &'a str,
    digest: Vec<u8>,
    now: i64,
}

impl<'a> AssignmentWrite<'a> {
    pub(super) fn new(
        id: &'a str,
        method: &'static str,
        principal: &'a str,
        request: &impl serde::Serialize,
        now: i64,
    ) -> Result<Self> {
        validate_ulid(id)?;
        let payload = serde_json::to_value(request).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "assignment request could not be encoded",
            )
        })?;
        Ok(Self {
            id,
            method,
            principal,
            digest: canonical::digest(&payload)?,
            now,
        })
    }

    pub(super) fn replay<T: serde::de::DeserializeOwned>(
        &self,
        conn: &Connection,
    ) -> Result<Option<T>> {
        if let Some((principal, method, digest, result)) = write_binding(conn, self.id)? {
            if principal != self.principal || method != self.method || digest != self.digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "assignment operation ID is already bound",
                ));
            }
            return serde_json::from_str(&result)
                .map(Some)
                .map_err(|error| Error::new(ErrorCode::Internal, error.to_string()));
        }
        if command_binding(conn, self.id)?.is_some() {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "assignment operation ID is already in use",
            ));
        }
        Ok(None)
    }
}

impl Store {
    pub fn local_project_manager(&self, principal: &str) -> Result<Option<ProjectAssignment>> {
        self.ensure_committed_reads()?;
        local_project_manager_on(&self.connection, principal)
    }

    pub fn project_manager_task_project(&self, principal: &str) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        Ok(local_task_assignment_on(&self.connection, principal)?.map(|lease| lease.project))
    }

    pub fn require_project_manager_task_project(
        &self,
        principal: &str,
        requested: Option<&str>,
    ) -> Result<String> {
        self.ensure_committed_reads()?;
        require_local_task_project_on(&self.connection, principal, requested)
    }

    pub fn project_assignment(&self, principal: &str, project: &str) -> Result<ProjectAssignment> {
        self.ensure_committed_reads()?;
        authorize_project(&self.connection, principal, project)?;
        read_assignment(&self.connection, project)
    }

    pub fn claim_project_manager(
        &mut self,
        principal: &str,
        request: &ProjectAssignmentClaimRequest,
        now: i64,
    ) -> Result<Change<ProjectAssignmentResult>> {
        request.validate()?;
        let write = AssignmentWrite::new(&request.id, CLAIM, principal, request, now)?;
        self.change_project_assignment(write, |tx| {
            let (registration, caller) = authorize_project(tx, principal, &request.project)?;
            project_transfer::require_no_intent(tx, &request.project)?;
            let (id, generation) = match (&request.manager, &caller) {
                (Some(ProjectManagerIdentity::Remote { .. }), _) => {
                    return Err(Error::new(
                        ErrorCode::Unsupported,
                        "remote manager grants are not supported",
                    ));
                }
                (Some(ProjectManagerIdentity::Local { agent, generation }), _) => {
                    (agent, *generation)
                }
                (None, Some(agent)) => (&agent.id, agent.generation),
                (None, None) => {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "Owner claim requires a manager",
                    ));
                }
            };
            if let Some(caller) = &caller
                && (caller.id != *id
                    || caller.generation != generation
                    || !registration.actions.iter().any(|action| action == CLAIM))
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "project policy does not allow this Agent claim",
                ));
            }
            let current = read_assignment(tx, &request.project)?;
            if request.manager.is_some() && request.expected_revision.is_none() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "explicit manager claim requires the current assignment revision",
                ));
            }
            if request
                .expected_revision
                .is_some_and(|expected| expected != current.revision)
            {
                return Err(Error::new(
                    ErrorCode::StaleAssignment,
                    format!(
                        "assignment revision changed to {}; read it before claiming",
                        current.revision
                    ),
                ));
            }
            if current.manager.is_some() {
                return Ok((
                    assignment_result(current, ProjectAssignmentOutcome::Occupied),
                    Vec::new(),
                ));
            }
            let num = parse_agent_id(id)?;
            let agent = load_agent_by_num(tx, num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "manager Agent was not found"))?;
            if agent.generation != generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "manager generation changed",
                ));
            }
            if agent.project != request.project
                || agent.parent.is_some()
                || agent.observe_only
                || agent.archived
                || agent.chat
                || !manager_live(agent.state)
                || !registration
                    .profiles
                    .iter()
                    .any(|profile| profile == &agent.profile)
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "claim requires a live, approved root Agent in the registered project",
                ));
            }
            require_no_retained_root_writers(tx, &request.project, Some(num))?;
            let managed = workspace::load_workspace(tx, num)?;
            if let Some(workspace) = &managed
                && (workspace.phase != core::WorkspacePhase::Ready
                    || workspace.target_generation != generation
                    || agent.workspace.as_deref() != Some(workspace.worktree_path.as_str())
                    || core::workspace_path_key(&workspace.repo_common_dir)
                        != core::workspace_path_key(&registration.repo_common_dir))
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "retained manager worktree is not ready in the current registered repository",
                ));
            }
            write_next_assignment(tx, &current, Some((num, generation)), None)?;
            if let Some(workspace) = managed {
                bind_manager_workspace(tx, &request.project, &workspace.worktree_path, false)?;
            }
            Ok((
                assignment_result(
                    read_assignment(tx, &request.project)?,
                    ProjectAssignmentOutcome::Claimed,
                ),
                Vec::new(),
            ))
        })
    }

    pub fn replay_project_manager_launch(
        &self,
        request: &ProjectAssignmentLaunchRequest,
        now: i64,
    ) -> Result<Option<ProjectAssignmentResult>> {
        self.ensure_committed_reads()?;
        AssignmentWrite::new(&request.id, LAUNCH, "owner", request, now)?.replay(&self.connection)
    }

    pub fn launch_project_manager(
        &mut self,
        request: &ProjectAssignmentLaunchRequest,
        prepared: Result<(CommandSubmission, Option<WorkspacePreparationInput>)>,
        owner_process: Option<&OwnerProcess>,
        now: i64,
    ) -> Result<(Change<ProjectAssignmentResult>, Option<String>)> {
        request.validate()?;
        let write = AssignmentWrite::new(&request.id, LAUNCH, "owner", request, now)?;
        let limits = self.hierarchy_limits;
        // Scheduling is for fresh admission only, never a receipt replay.
        let mut linked_id = None;
        let change = self.change_project_assignment(write, |tx| {
            let (registration, _) = authorize_project(tx, "owner", &request.project)?;
            let current = read_assignment(tx, &request.project)?;
            if current.manager.is_some() {
                return Ok((
                    assignment_result(current, ProjectAssignmentOutcome::Occupied),
                    Vec::new(),
                ));
            }
            require_no_retained_root_writers(tx, &request.project, None)?;
            let (mut submission, preparation) = prepared?;
            let launch = &mut submission.request;
            if launch.id != request.id
                || launch.verb != "launch"
                || launch.args["profile"].as_str() != Some(request.profile.as_str())
                || !registration.actions.iter().any(|action| action == "launch")
                || !registration.profiles.contains(&request.profile)
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "manager launch binding differs from the approved project and profile",
                ));
            }
            let adopted = request.adopt_worktree.as_deref();
            // An adopted checkout binds the validated request path. A
            // prepared worktree binds nothing yet: the frozen placeholder
            // (`pending-*`) is never stored. Admission finalizes the
            // standard path with the admitted Agent ID in the same
            // transaction, and the binding below reads that admitted row.
            let adopted_path = match (adopted, preparation.is_some()) {
                (None, true) => {
                    if launch.args["workspace"].as_str() != Some(registration.checkout.as_str()) {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "manager worktree must start from the registered checkout",
                        ));
                    }
                    None
                }
                (Some(_), false) => {
                    // The router has normalized the request path and verified
                    // its Git identity before freezing this launch.
                    let workspace = required_string(&launch.args, "workspace")?;
                    workspace::require_absolute_workspace_path(&workspace)?;
                    require_no_adoption_writers(tx, &workspace)?;
                    Some(workspace)
                }
                _ => {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "manager launch prepares a worktree or adopts a checkout, never both",
                    ));
                }
            };
            launch.args["registered_project"] = json!(request.project);
            launch.args[MANAGER_LAUNCH_ARG] = json!(registration.revision);
            if request.task_authority {
                launch.args[PROJECT_MANAGER_TASK_AUTHORITY_ARG] = json!(true);
            }
            if request.read_decisions {
                launch.args[PROJECT_MANAGER_DECISIONS_ARG] = json!(registration.revision);
                // No policy text in the launch or its linked SEND.
                launch.args["text"] = json!(READ_DECISIONS);
            }
            let mut admission =
                admission::submit_tx(tx, "owner", submission, preparation, now, limits)?;
            annotate_owner_events(tx, &mut admission.events, owner_process)?;
            let bound_path = match adopted_path {
                Some(workspace) => workspace,
                None => {
                    let agent_id = admission.command.target.as_deref().ok_or_else(|| {
                        Error::new(ErrorCode::Internal, "manager launch admitted no Agent")
                    })?;
                    workspace::load_workspace(tx, parse_agent_id(agent_id)?)?
                        .map(|workspace| workspace.worktree_path)
                        .ok_or_else(|| {
                            Error::new(
                                ErrorCode::SourceIntegrity,
                                "manager worktree record absent after admission",
                            )
                        })?
                }
            };
            bind_manager_workspace(tx, &request.project, &bound_path, adopted.is_some())?;
            linked_id = admission.linked_command.map(|send| send.id);
            let result = ProjectAssignmentResult {
                assignment: read_assignment(tx, &request.project)?,
                outcome: ProjectAssignmentOutcome::LaunchAdmitted,
                command_id: Some(admission.command.id),
            };
            Ok((result, admission.events))
        })?;
        Ok((change, linked_id))
    }

    pub fn release_project_manager(
        &mut self,
        principal: &str,
        request: &ProjectAssignmentReleaseRequest,
        now: i64,
    ) -> Result<Change<ProjectAssignmentResult>> {
        request.validate()?;
        let write = AssignmentWrite::new(&request.id, RELEASE, principal, request, now)?;
        self.change_project_assignment(write, |tx| {
            let (_, caller) = authorize_project(tx, principal, &request.project)?;
            let current = read_assignment(tx, &request.project)?;
            let local = caller.as_ref().map(|agent| ProjectManagerIdentity::Local {
                agent: agent.id.clone(),
                generation: agent.generation,
            });
            if local.is_some() && local != current.manager {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "only the current manager or Owner can release",
                ));
            }
            project_transfer::require_no_intent(tx, &request.project)?;
            let outcome = if current.epoch != request.expected_epoch {
                ProjectAssignmentOutcome::StaleEpoch
            } else if current.manager.is_none() {
                ProjectAssignmentOutcome::Vacant
            } else if startup_blocks_release(tx, &current)? {
                ProjectAssignmentOutcome::StartupUncertain
            } else {
                write_next_assignment(tx, &current, None, None)?;
                ProjectAssignmentOutcome::Released
            };
            Ok((
                assignment_result(read_assignment(tx, &request.project)?, outcome),
                Vec::new(),
            ))
        })
    }

    pub(super) fn change_project_assignment<T: serde::Serialize + serde::de::DeserializeOwned>(
        &mut self,
        write: AssignmentWrite<'_>,
        apply: impl FnOnce(&Transaction<'_>) -> Result<(T, Vec<Event>)>,
    ) -> Result<Change<T>> {
        self.ensure_committed_reads()?;
        if let Some(value) = write.replay(&self.connection)? {
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some(value) = write.replay(&tx)? {
                return Ok(Change {
                    value,
                    events: Vec::new(),
                });
            }
            validate_id_age(write.id, write.now)?;
            let (value, events) = apply(&tx)?;
            coordination::retain_write_tx(
                &tx,
                write.id,
                write.principal,
                write.method,
                &write.digest,
                &json!(value),
                write.now,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change { value, events })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn check_assignment_dispatch(&self, id: &str) -> Result<()> {
        let command = load_command_record(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "assignment command not found"))?;
        check_dispatch(&self.connection, &command)
    }
}

fn authorize_project(
    conn: &Connection,
    principal: &str,
    project: &str,
) -> Result<(core::api::ProjectRegistrationView, Option<Agent>)> {
    let caller = match hierarchy::parse_caller(conn, principal)? {
        hierarchy::Caller::Owner => None,
        hierarchy::Caller::Agent { num, .. } => {
            let agent = load_agent_by_num(conn, num)?.ok_or_else(|| {
                Error::new(ErrorCode::StaleGeneration, "assignment caller disappeared")
            })?;
            if agent.project != project || agent.chat || agent.observe_only {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "assignment is outside the caller's registered project",
                ));
            }
            Some(agent)
        }
    };
    let registration = projects::project_registration_tx(conn, project)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "project registration was not found"))?;
    Ok((registration, caller))
}

fn assignment_result(
    assignment: ProjectAssignment,
    outcome: ProjectAssignmentOutcome,
) -> ProjectAssignmentResult {
    ProjectAssignmentResult {
        assignment,
        outcome,
        command_id: None,
    }
}

fn manager_live(state: AgentState) -> bool {
    matches!(
        state,
        AgentState::Idle | AgentState::Busy | AgentState::Waiting
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct LocalTaskAssignment {
    pub(super) project: String,
    pub(super) epoch: i64,
    pub(super) revision: i64,
}

pub(super) fn local_task_assignment_on(
    conn: &Connection,
    principal: &str,
) -> Result<Option<LocalTaskAssignment>> {
    Ok(
        local_project_manager_on(conn, principal)?.map(|assignment| LocalTaskAssignment {
            project: assignment.project,
            epoch: assignment.epoch,
            revision: assignment.revision,
        }),
    )
}

pub(super) fn local_project_manager_on(
    conn: &Connection,
    principal: &str,
) -> Result<Option<ProjectAssignment>> {
    let (num, id) = match hierarchy::parse_caller(conn, principal) {
        Ok(hierarchy::Caller::Agent { num, id, .. }) => (num, id),
        Ok(hierarchy::Caller::Owner) => return Ok(None),
        Err(error)
            if matches!(
                error.code,
                ErrorCode::StaleGeneration | ErrorCode::NotAllowed
            ) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let Some(agent) = load_agent_by_num(conn, num)? else {
        return Ok(None);
    };
    let project = agent.project;
    let assignment = read_assignment(conn, &project)?;
    if !matches!(&assignment.manager, Some(ProjectManagerIdentity::Local { agent, .. }) if agent == &id)
        || assignment.task_methods.is_empty()
        || projects::project_registration_tx(conn, &project)?.is_none()
    {
        return Ok(None);
    }
    Ok(Some(assignment))
}

pub(super) fn require_local_task_project_on(
    conn: &Connection,
    principal: &str,
    requested: Option<&str>,
) -> Result<String> {
    local_task_assignment_on(conn, principal)?
        .map(|lease| lease.project)
        .filter(|project| requested.is_none_or(|requested| requested == project))
        .ok_or_else(local_task_scope_refusal)
}

pub(super) fn local_task_scope_refusal() -> Error {
    Error::new(
        ErrorCode::NotAllowed,
        "Task access requires an active Project manager delegation",
    )
}

type AssignmentRow = (Option<i64>, Option<i64>, i64, i64);

fn load_row(conn: &Connection, project: &str) -> Result<Option<AssignmentRow>> {
    conn.query_row(
        "SELECT manager, manager_generation, epoch, revision FROM project_assignments WHERE project=?1",
        [project],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    ).optional().map_err(sql_error!())
}

fn startup_blocks_release(conn: &Connection, assignment: &ProjectAssignment) -> Result<bool> {
    let Some(id) = &assignment.start_command_id else {
        return Ok(false);
    };
    let Some(start) = load_command(conn, id)? else {
        return Ok(false);
    };
    // Operator release can revoke a blocked pre-native launch. Its uncertain
    // effect and capacity remain retained independently of the assignment.
    let preparation_unknown = start.verb == "launch"
        && start.generation == Some(0)
        && start
            .outcome
            .as_ref()
            .is_some_and(|outcome| outcome["stage"] == "workspace");
    Ok(start.state == CommandState::Dispatched
        || start.state == CommandState::Unknown && !preparation_unknown)
}

pub(super) fn read_assignment(conn: &Connection, project: &str) -> Result<ProjectAssignment> {
    let (num, generation, epoch, revision) = load_row(conn, project)?.unwrap_or((None, None, 0, 0));
    let (workspace, start_command_id, state, remote, task_authority, decision_registration) = conn
        .query_row(
            "SELECT a.workspace_path, a.start_command, c.state, a.remote_manager,
                    COALESCE(c.state='applied' AND c.principal='owner' AND c.verb='launch'
                        AND c.target=a.manager AND json_extract(c.args,'$.registered_project')=a.project
                        AND json_type(c.args, ?2)='true', 0),
                    CASE WHEN c.generation=a.manager_generation AND json_type(c.args, ?3)='integer'
                         AND NOT EXISTS (SELECT 1 FROM project_transfers WHERE project=a.project)
                    THEN (SELECT revision FROM project_registrations r
                          WHERE r.id=a.project AND r.revision=json_extract(c.args, ?3)) END
             FROM project_assignments a LEFT JOIN commands c ON c.id=a.start_command
             WHERE a.project=?1",
            params![project, format!("$.{PROJECT_MANAGER_TASK_AUTHORITY_ARG}"), format!("$.{PROJECT_MANAGER_DECISIONS_ARG}")],
            |row| Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, bool>(4)?,
                row.get::<_, Option<i64>>(5)?,
            )),
        )
        .optional()
        .map_err(sql_error!())?
        .unwrap_or_default();
    let mut task_methods = Vec::new();
    let (manager, state) = if let Some(remote) = remote {
        (
            Some(serde_json::from_str(&remote).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "stored remote manager is invalid",
                )
            })?),
            ProjectAssignmentState::Active,
        )
    } else if let Some((num, generation)) = num.zip(generation) {
        let state = match state.as_deref() {
            Some("unknown") => ProjectAssignmentState::Blocked,
            Some("accepted" | "queued" | "dispatched") => ProjectAssignmentState::Starting,
            _ => match load_agent_by_num(conn, num)? {
                Some(agent) if agent.generation == generation && manager_live(agent.state) => {
                    if task_authority
                        && agent.project == project
                        && agent.own_identity
                        && !agent.archived
                        && !agent.chat
                        && !agent.observe_only
                        && agent.parent.is_none()
                    {
                        task_methods = PROJECT_MANAGER_TASK_METHODS
                            .iter()
                            .map(|method| (*method).to_owned())
                            .collect();
                    }
                    ProjectAssignmentState::Active
                }
                _ => ProjectAssignmentState::Blocked,
            },
        };
        (
            Some(ProjectManagerIdentity::Local {
                agent: format_agent_id(num),
                generation,
            }),
            state,
        )
    } else {
        (None, ProjectAssignmentState::Vacant)
    };
    Ok(ProjectAssignment {
        project: project.to_owned(),
        manager,
        epoch,
        revision,
        state,
        workspace,
        start_command_id,
        decision_registration_revision: decision_registration.filter(|_| !task_methods.is_empty()),
        task_methods,
    })
}

pub(super) fn write_next_assignment(
    tx: &Transaction<'_>,
    current: &ProjectAssignment,
    manager: Option<(i64, i64)>,
    start: Option<&str>,
) -> Result<()> {
    let epoch = next_epoch(current.epoch)?;
    let revision = next_epoch(current.revision)?;
    let (manager, generation) = manager.map_or((None, None), |(num, generation)| {
        (Some(num), Some(generation))
    });
    db!(tx.execute(
        "INSERT INTO project_assignments(project,manager,manager_generation,epoch,revision,start_command)
         VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(project) DO UPDATE SET manager=excluded.manager,
             manager_generation=excluded.manager_generation, epoch=excluded.epoch,
             revision=excluded.revision, start_command=excluded.start_command,
             remote_manager=NULL,remote_anchor=NULL,remote_anchor_generation=NULL,
             workspace_path=CASE WHEN excluded.manager IS NOT NULL THEN workspace_path END,
             workspace_adopted=CASE WHEN excluded.manager IS NULL THEN 0 ELSE workspace_adopted END",
        params![current.project,manager,generation,epoch,revision,start],
    ));
    Ok(())
}

pub(super) fn clear_failed_preparation(
    tx: &Transaction<'_>,
    agent: &Agent,
    command_id: &str,
) -> Result<()> {
    let assignment = read_assignment(tx, &agent.project)?;
    if assignment.start_command_id.as_deref() == Some(command_id)
        && assignment.manager
            == Some(ProjectManagerIdentity::Local {
                agent: agent.id.clone(),
                generation: 1,
            })
    {
        write_next_assignment(tx, &assignment, None, None)?;
    }
    Ok(())
}

pub(super) fn next_epoch(epoch: i64) -> Result<i64> {
    epoch
        .checked_add(1)
        .ok_or_else(|| Error::new(ErrorCode::BadState, "assignment sequence exhausted"))
}

/// Record the current workspace binding for a manager assignment, separate
/// from the historical creator receipt (`start_command`). The binding moves
/// with the assignment: a fresh manager launch overwrites it, release clears
/// it, resume keeps it. A bound worktree is never removed; an adopted checkout
/// additionally never becomes a cleanup artifact.
pub(super) fn bind_manager_workspace(
    tx: &Transaction<'_>,
    project: &str,
    path: &str,
    adopted: bool,
) -> Result<()> {
    cleanup::require_workspace_unreserved(tx, path, None)?;
    let mut rows = tx.prepare(
        "SELECT workspace_path FROM project_assignments WHERE workspace_path IS NOT NULL AND project <> ?1
         UNION ALL SELECT worktree_path FROM workspaces WHERE phase <> 'removed'
         AND (?2 OR worktree_path <> ?3)",
    )
        .map_err(sql_error!())?;
    for other in rows
        .query_map(params![project, adopted, path], |row| {
            row.get::<_, String>(0)
        })
        .map_err(sql_error!())?
    {
        if workspaces_overlap(path, &other.map_err(sql_error!())?) {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "bound worktree overlaps a retained worktree",
            ));
        }
    }
    db!(tx.execute(
        "UPDATE project_assignments SET workspace_path = ?1, workspace_adopted = ?2 WHERE project = ?3",
        params![path, i64::from(adopted), project],
    ));
    Ok(())
}

fn require_no_retained_root_writers(
    tx: &Transaction<'_>,
    project: &str,
    selected: Option<i64>,
) -> Result<()> {
    if let Some(other) = organization::retained_root_writers(tx, project, selected, 1)?.first() {
        return Err(Error::new(
            ErrorCode::LegacyProjectWriters,
            format!(
                "{} retains independent control or workspace custody in this project",
                format_agent_id(*other)
            ),
        ));
    }
    Ok(())
}

fn require_no_adoption_writers(tx: &Transaction<'_>, path: &str) -> Result<()> {
    let mut statement = tx
        .prepare(
            "SELECT workspace FROM agents a WHERE workspace IS NOT NULL
         AND (a.state IN ('created','starting','idle','busy','waiting','unknown')
              OR EXISTS (SELECT 1 FROM processes p WHERE p.state <> 'exited'
                         AND p.owner IN ('agent:a' || a.id || '#' || a.generation,
                                         'workspace:a' || a.id || '#' || a.generation)))",
        )
        .map_err(sql_error!())?;
    for other in statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?
    {
        if workspaces_overlap(path, &other.map_err(sql_error!())?) {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "adopted checkout overlaps a live Agent workspace",
            ));
        }
    }
    Ok(())
}

fn workspaces_overlap(a: &str, b: &str) -> bool {
    workspace::managed_path_contains(a, b) || workspace::managed_path_contains(b, a)
}

/// Whether any current assignment binds this worktree path. The binding is
/// currency by itself: release clears it and a new launch overwrites it, so a
/// set path always names a live assignment.
pub(super) fn workspace_path_bound(conn: &Connection, path: &str) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM project_assignments WHERE workspace_path = ?1)",
        [path],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(super) fn reserve_launch(
    tx: &Transaction<'_>,
    project: &str,
    manager: i64,
    command_id: &str,
) -> Result<()> {
    let current = read_assignment(tx, project)?;
    if current.manager.is_some() {
        return Err(Error::new(
            ErrorCode::AssignmentOccupied,
            "project already has a manager",
        ));
    }
    write_next_assignment(tx, &current, Some((manager, 1)), Some(command_id))
}

pub(super) fn advance_resume(
    tx: &Transaction<'_>,
    agent: &Agent,
    manager: i64,
    next_generation: i64,
    command_id: &str,
) -> Result<()> {
    if load_row(tx, &agent.project)?.is_some_and(|(num, generation, _, _)| {
        num == Some(manager) && generation == Some(agent.generation)
    }) {
        project_transfer::require_no_intent(tx, &agent.project)?;
        let current = read_assignment(tx, &agent.project)?;
        write_next_assignment(
            tx,
            &current,
            Some((manager, next_generation)),
            Some(command_id),
        )?;
    }
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct Binding {
    project: String,
    epoch: i64,
    manager: Option<i64>,
    generation: Option<i64>,
}

struct EffectContext {
    projects: Vec<Binding>,
    caller: Option<Agent>,
    target: Option<Agent>,
}

fn effect_context(
    conn: &Connection,
    principal: &str,
    verb: &str,
    args: &Value,
    target: Option<i64>,
) -> Result<EffectContext> {
    if matches!(verb, "mail.send" | "attention.emit" | "attach" | "detach") {
        return Ok(EffectContext {
            projects: Vec::new(),
            caller: None,
            target: None,
        });
    }
    let target = target
        .map(|num| load_agent_by_num(conn, num))
        .transpose()?
        .flatten();
    let caller = principal
        .strip_prefix("agent:")
        .and_then(|name| name.split_once(':'))
        .map(|(id, _)| parse_agent_id(id).and_then(|num| load_agent_by_num(conn, num)))
        .transpose()?
        .flatten();
    let mut projects = Vec::new();
    let target_project = target
        .as_ref()
        .filter(|a| !a.chat)
        .map(|a| a.project.as_str());
    let caller_project = caller
        .as_ref()
        .filter(|a| !a.chat)
        .map(|a| a.project.as_str());
    let rule_project = principal.strip_prefix("project:");
    let repository = matches!(verb, "git.fetch" | "git.integrate")
        .then(|| args.get("repository")?.as_str())
        .flatten();
    for project in [target_project, caller_project, rule_project, repository]
        .into_iter()
        .flatten()
    {
        if !project.is_empty()
            && !projects.iter().any(|b: &Binding| b.project == project)
            && let Some((manager, generation, epoch, _)) = load_row(conn, project)?
        {
            projects.push(Binding {
                project: project.to_owned(),
                epoch,
                manager,
                generation,
            });
        }
    }
    Ok(EffectContext {
        projects,
        caller,
        target,
    })
}

fn enforce_agent(
    conn: &Connection,
    principal: &str,
    caller: Option<&Agent>,
    target: Option<&Agent>,
    bindings: &[Binding],
) -> Result<()> {
    if bindings.is_empty() || !principal.starts_with("agent:") {
        return Ok(());
    }
    let caller = caller
        .ok_or_else(|| Error::new(ErrorCode::StaleGeneration, "assignment caller disappeared"))?;
    hierarchy::parse_caller(conn, principal)?;
    project_transfer::fence(conn, principal, "coordination", Some(caller), None)?;
    for binding in bindings {
        let eligible = assignment_team_member(
            conn,
            caller,
            &binding.project,
            binding.manager.zip(binding.generation),
        )? && target.is_none_or(|a| {
            let manager = binding.manager.map(format_agent_id);
            a.project == binding.project
                && manager.is_some_and(|manager| a.id == manager || a.root == manager)
        });
        if !eligible {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "controlling a managed project requires the current assignment",
            ));
        }
    }
    Ok(())
}

pub(super) fn queued_launch_epoch(
    conn: &Connection,
    principal: &str,
    project: &str,
    args: &Value,
) -> Result<i64> {
    let Some((manager, manager_generation, epoch, _)) = load_row(conn, project)? else {
        return Ok(0);
    };
    let binding = manager.zip(manager_generation);
    let parent = args.get("parent").and_then(Value::as_str);
    if let Some(id) = parent {
        let agent = load_agent_by_num(conn, parse_agent_id(id)?)?;
        if !agent
            .filter(|agent| manager_live(agent.state))
            .map(|agent| assignment_team_member(conn, &agent, project, binding))
            .transpose()?
            .unwrap_or(false)
        {
            return Err(Error::new(
                ErrorCode::StaleAssignment,
                "queued launch parent is outside the current project assignment",
            ));
        }
    }
    if let Some((id, generation)) = principal
        .strip_prefix("agent:")
        .and_then(|value| value.split_once(':'))
    {
        let caller = load_agent_by_num(conn, parse_agent_id(id)?)?
            .filter(|agent| generation.parse::<i64>() == Ok(agent.generation))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "queued launch caller generation changed",
                )
            })?;
        if !assignment_team_member(conn, &caller, project, binding)? {
            return Err(Error::new(
                ErrorCode::StaleAssignment,
                "queued launch caller is outside the current project assignment",
            ));
        }
    }
    Ok(epoch)
}

fn assignment_team_member(
    conn: &Connection,
    caller: &Agent,
    project: &str,
    manager_assignment: Option<(i64, i64)>,
) -> Result<bool> {
    let Some((num, generation)) = manager_assignment else {
        return Ok(false);
    };
    let manager = format_agent_id(num);
    let registration = projects::project_registration_tx(conn, project)?;
    Ok(registration.is_some()
        && load_agent_by_num(conn, num)?
            .is_some_and(|agent| agent.generation == generation && manager_live(agent.state))
        && caller.project == project
        && (caller.id == manager || caller.root == manager))
}

fn enforce_launch(
    conn: &Connection,
    principal: &str,
    verb: &str,
    id: &str,
    args: &Value,
    target: Option<&Agent>,
    bindings: &[Binding],
) -> Result<()> {
    if is_start_verb(verb)
        && let Some(agent) = target
        && let Some((anchor, _)) = remote_managers::team_anchor(conn, &agent.project)?
    {
        let anchor = format_agent_id(anchor);
        if agent.id == anchor
            || (agent.root != anchor
                && !project_transfer::successor_launch(conn, principal, verb, id, args, agent)?)
        {
            return Err(Error::new(
                ErrorCode::AssignmentOccupied,
                "startup is outside the remote manager's retained team",
            ));
        }
    }
    if is_start_verb(verb)
        && let Some(agent) = target
        && let Some(binding) = bindings
            .iter()
            .find(|binding| binding.project == agent.project)
        && let Some(manager) = binding.manager
        && agent.root != format_agent_id(manager)
        && !project_transfer::successor_launch(conn, principal, verb, id, args, agent)?
    {
        return Err(Error::new(
            ErrorCode::AssignmentOccupied,
            "project already has a manager; startup requires its current team",
        ));
    }
    Ok(())
}

pub(super) fn capture_binding(
    tx: &Transaction<'_>,
    command: &CommandInsert<'_>,
) -> Result<Option<String>> {
    let EffectContext {
        mut projects,
        caller,
        target,
    } = effect_context(
        tx,
        command.principal,
        command.verb,
        command.args,
        command.target,
    )?;
    if let Some(expected) = command.args.get("assignment_epoch") {
        let expected = expected
            .as_i64()
            .filter(|value| *value >= 0)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "assignment_epoch must be a nonnegative integer",
                )
            })?;
        if projects.len() > 1 || projects.first().map_or(0, |binding| binding.epoch) != expected {
            return Err(Error::new(
                ErrorCode::StaleAssignment,
                "project assignment epoch changed before admission",
            ));
        }
    }
    project_transfer::fence(
        tx,
        command.principal,
        command.verb,
        caller.as_ref(),
        target.as_ref(),
    )?;
    enforce_launch(
        tx,
        command.principal,
        command.verb,
        command.id,
        command.args,
        target.as_ref(),
        &projects,
    )?;
    enforce_agent(
        tx,
        command.principal,
        caller.as_ref(),
        target.as_ref(),
        &projects,
    )?;
    if let Some(target) = &target
        && command.link_kind == Some("send")
        && let Some(parent) = command.parent_command
        && let Some(parent) = load_command(tx, parent)?
        && parent.verb == "resume"
        && let Some(binding) = projects.iter_mut().find(|b| b.project == target.project)
        && binding.manager == command.target
        && binding.generation == Some(target.generation)
    {
        binding.epoch = next_epoch(binding.epoch)?;
        binding.generation = command.generation;
    }
    if projects.is_empty() {
        Ok(None)
    } else {
        encode_json(&projects).map(Some)
    }
}

pub(super) fn check_dispatch(conn: &Connection, command: &CommandRecord) -> Result<()> {
    if let Some(revision) = command
        .command
        .args
        .get(MANAGER_LAUNCH_ARG)
        .and_then(Value::as_i64)
    {
        let project = required_string(&command.command.args, "registered_project")?;
        if !projects::project_registration_tx(conn, &project)?
            .is_some_and(|registration| registration.revision == revision)
        {
            return Err(Error::new(
                ErrorCode::StaleAssignment,
                "manager launch registration changed",
            ));
        }
    }
    // A switch that continues in a project carries the target registration
    // the worker verified before preparation. Reuse the same revision gate
    // before Git, before setup and before native dispatch, and recheck the
    // frozen checkout identity before any effect.
    if let Some(revision) = command
        .command
        .args
        .get(core::api::SWITCH_PROJECT_REVISION_ARG)
        .and_then(Value::as_i64)
    {
        let project = required_string(&command.command.args, "registered_project")?;
        let Some(registration) = projects::project_registration_tx(conn, &project)? else {
            return Err(Error::new(
                ErrorCode::StaleAssignment,
                "switch target registration changed",
            ));
        };
        if registration.revision != revision {
            return Err(Error::new(
                ErrorCode::StaleAssignment,
                "switch target registration changed",
            ));
        }
        if let Some(parent) = command.command.args["parent"].as_str() {
            project_transfer::require_no_intent(conn, &project)?;
            let assignment = read_assignment(conn, &project)?;
            if assignment.state != ProjectAssignmentState::Active
                || !matches!(assignment.manager, Some(ProjectManagerIdentity::Local { agent, .. }) if agent == parent)
            {
                return Err(Error::new(
                    ErrorCode::StaleAssignment,
                    "continuation manager is no longer active",
                ));
            }
        }
        let workspace = required_string(&command.command.args, "workspace")?;
        if workspace != registration.checkout {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "switch workspace differs from its target registration",
            ));
        }
        if let Some(agent_num) = command.target
            && let Some(workspace) = workspace::load_workspace(conn, agent_num)?
            && (workspace.repo_path != registration.checkout
                || workspace.repo_common_dir != registration.repo_common_dir
                || workspace.project != registration.checkout)
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "switch workspace preparation differs from its target registration",
            ));
        }
        if let Some(preparation) = command.command.args.get("workspace_preparation") {
            let repo_path = preparation.get("repo_path").and_then(Value::as_str);
            let repo_common_dir = preparation.get("repo_common_dir").and_then(Value::as_str);
            let preparation_project = preparation.get("project").and_then(Value::as_str);
            if repo_path != Some(registration.checkout.as_str())
                || repo_common_dir != Some(registration.repo_common_dir.as_str())
                || preparation_project != Some(registration.checkout.as_str())
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "switch workspace preparation differs from its target registration",
                ));
            }
        }
    }
    let EffectContext {
        projects,
        caller,
        target,
    } = effect_context(
        conn,
        &command.command.principal,
        &command.command.verb,
        &command.command.args,
        command.target,
    )?;
    let retained: Option<String> = db!(conn.query_row(
        "SELECT assignment_binding FROM commands WHERE id=?1",
        [&command.command.id],
        |r| r.get(0),
    ));
    let retained = retained
        .as_deref()
        .map(serde_json::from_str::<Vec<Binding>>)
        .transpose()
        .map_err(|error| Error::new(ErrorCode::Internal, error.to_string()))?
        .unwrap_or_default();
    if retained != projects {
        return Err(Error::new(
            ErrorCode::StaleAssignment,
            "project assignment epoch changed before dispatch",
        ));
    }
    project_transfer::fence(
        conn,
        &command.command.principal,
        &command.command.verb,
        caller.as_ref(),
        target.as_ref(),
    )?;
    enforce_launch(
        conn,
        &command.command.principal,
        &command.command.verb,
        &command.command.id,
        &command.command.args,
        target.as_ref(),
        &projects,
    )?;
    enforce_agent(
        conn,
        &command.command.principal,
        caller.as_ref(),
        target.as_ref(),
        &projects,
    )
}

pub(super) fn coordination_binding(conn: &Connection, principal: &str) -> Result<Option<String>> {
    if !principal.starts_with("agent:") {
        return Ok(None);
    }
    let EffectContext {
        projects, caller, ..
    } = effect_context(conn, principal, "coordination", &Value::Null, None)?;
    enforce_agent(conn, principal, caller.as_ref(), None, &projects)?;
    if projects.is_empty() {
        Ok(None)
    } else {
        encode_json(&projects).map(Some)
    }
}

pub(super) fn authorize_coordination(
    conn: &Connection,
    principal: &str,
    target: Option<i64>,
) -> Result<()> {
    if !principal.starts_with("agent:") {
        return Ok(());
    }
    let EffectContext {
        projects,
        caller,
        target,
    } = effect_context(conn, principal, "coordination", &Value::Null, target)?;
    enforce_agent(conn, principal, caller.as_ref(), target.as_ref(), &projects)
}

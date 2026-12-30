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
        Ok(Self {
            id,
            method,
            principal,
            digest: canonical::digest_serializable(request)?,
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
            require_no_retained_root_writers(tx, &request.project, Some(num))?;
            assign_existing(tx, &registration, &current, &agent)?;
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
            launch.args[MANAGER_LAUNCH_ARG] = json!(true);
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
        self.task_write(|tx| {
            if let Some(value) = write.replay(tx)? {
                return Ok(Change {
                    value,
                    events: Vec::new(),
                });
            }
            validate_id_age(write.id, write.now)?;
            let (value, events) = apply(tx)?;
            coordination::retain_write_tx(
                tx,
                write.id,
                write.principal,
                write.method,
                &write.digest,
                &json!(value),
                write.now,
            )?;
            Ok(Change { value, events })
        })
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

pub(super) fn assign_existing(
    tx: &Transaction<'_>,
    project: &core::api::ProjectRegistrationView,
    current: &ProjectAssignment,
    agent: &Agent,
) -> Result<()> {
    if agent.project != project.id
        || agent.parent.is_some()
        || agent.observe_only
        || agent.archived
        || agent.chat
        || !manager_live(agent.state)
        || !project.profiles.contains(&agent.profile)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "manager must be a live, approved root Agent in this project",
        ));
    }
    let num = parse_agent_id(&agent.id)?;
    let managed = workspace::load_workspace(tx, num)?;
    if let Some(workspace) = &managed
        && (workspace.phase != core::WorkspacePhase::Ready
            || workspace.target_generation != agent.generation
            || agent.workspace.as_deref() != Some(workspace.worktree_path.as_str())
            || !core::workspace_paths_equal(&workspace.repo_common_dir, &project.repo_common_dir))
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "manager worktree is not ready in the registered repository",
        ));
    }
    write_next_assignment(tx, current, Some((num, agent.generation)), None)?;
    if let Some(workspace) = managed {
        bind_manager_workspace(tx, &project.id, &workspace.worktree_path, false)?;
    }
    Ok(())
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
}

pub(super) fn local_task_assignment_on(
    conn: &Connection,
    principal: &str,
) -> Result<Option<LocalTaskAssignment>> {
    Ok(
        local_project_manager_on(conn, principal)?.map(|assignment| LocalTaskAssignment {
            project: assignment.project,
            epoch: assignment.epoch,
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

type AssignmentRow = (Option<i64>, Option<i64>, i64);

fn load_row(conn: &Connection, project: &str) -> Result<Option<AssignmentRow>> {
    conn.query_row(
        "SELECT manager, manager_generation, epoch FROM projects WHERE id=?1 AND epoch>0",
        [project],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .optional()
    .map_err(sql_error!())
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
    let (
        workspace,
        start_command_id,
        state,
        remote,
        task_authority,
        decision_registration,
        num,
        generation,
        epoch,
    ) = conn
        .query_row(
            "SELECT a.workspace_path, a.start_command, c.state, a.remote_manager,
                    COALESCE(c.state='applied' AND c.principal='owner' AND c.verb='launch'
                        AND c.target=a.manager AND json_extract(c.args,'$.registered_project')=a.id
                        AND json_type(c.args, ?2)='true', 0),
                    CASE WHEN c.generation=a.manager_generation AND a.transfer_intent IS NULL
                         AND a.checkout<>'' AND a.revision=json_extract(c.args, ?3)
                    THEN a.revision END, a.manager, a.manager_generation, a.epoch
             FROM projects a LEFT JOIN commands c ON c.id=a.start_command
             WHERE a.id=?1",
            params![
                project,
                format!("$.{PROJECT_MANAGER_TASK_AUTHORITY_ARG}"),
                format!("$.{PROJECT_MANAGER_DECISIONS_ARG}")
            ],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, bool>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                    row.get::<_, Option<i64>>(6)?,
                    row.get::<_, Option<i64>>(7)?,
                    row.get::<_, i64>(8)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?
        .unwrap_or_default();
    let mut task_methods = Vec::new();
    let (manager, state) = if let Some(remote) = remote {
        (
            Some(decode_typed_json(&remote)?),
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
        revision: epoch,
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
    let (manager, generation) = manager.unzip();
    db!(tx.execute(
        "UPDATE projects SET manager=?2,manager_generation=?3,epoch=?4,start_command=?5,
             remote_manager=NULL,remote_anchor=NULL,remote_anchor_generation=NULL,
             workspace_path=CASE WHEN ?2 IS NOT NULL THEN workspace_path END WHERE id=?1",
        params![current.project, manager, generation, epoch, start],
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
    let mut rows = tx
        .prepare(
            "SELECT workspace_path FROM projects WHERE workspace_path IS NOT NULL AND id <> ?1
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
        if workspace::workspace_paths_overlap(path, &other.map_err(sql_error!())?) {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "bound worktree overlaps a retained worktree",
            ));
        }
    }
    db!(tx.execute(
        "UPDATE projects SET workspace_path = ?1 WHERE id = ?2",
        params![path, project],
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
        if workspace::workspace_paths_overlap(path, &other.map_err(sql_error!())?) {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "adopted checkout overlaps a live Agent workspace",
            ));
        }
    }
    Ok(())
}

/// Whether any current assignment binds this worktree path. The binding is
/// currency by itself: release clears it and a new launch overwrites it, so a
/// set path always names a live assignment.
pub(super) fn workspace_path_bound(conn: &Connection, path: &str) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM projects WHERE workspace_path = ?1)",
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
    if load_row(tx, &agent.project)?.is_some_and(|(num, generation, _)| {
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

pub(super) fn queued_launch_epoch(
    conn: &Connection,
    principal: &str,
    project: &str,
    args: &Value,
) -> Result<i64> {
    let Some((manager, manager_generation, epoch)) = load_row(conn, project)? else {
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

/// Apply the current team's authority both when queuing and when dispatching.
pub(super) fn authorize(
    conn: &Connection,
    principal: &str,
    verb: &str,
    id: &str,
    args: &Value,
    target: Option<i64>,
) -> Result<()> {
    if principal == "owner"
        && let Some(id) = target
        && task_attempts::agent_task_scope_on(conn, id)?.is_some()
    {
        return Ok(());
    }
    if matches!(verb, "mail.send" | "attention.emit" | "attach" | "detach") {
        return Ok(());
    }
    let target = target
        .map(|num| load_agent_by_num(conn, num))
        .transpose()?
        .flatten();
    let caller = principal
        .strip_prefix("agent:")
        .and_then(|name| name.split_once(':'))
        .map(|(id, _)| load_agent_by_num(conn, parse_agent_id(id)?))
        .transpose()?
        .flatten();
    project_transfer::fence(conn, principal, verb, caller.as_ref(), target.as_ref())?;

    let target_project = target
        .as_ref()
        .filter(|a| !a.chat)
        .map(|a| a.project.as_str());
    if let Some(agent) = target.as_ref().filter(|a| !a.chat && is_start_verb(verb)) {
        let (manager, _, epoch) = load_row(conn, &agent.project)?.unwrap_or_default();
        if args
            .get("assignment_epoch")
            .is_some_and(|n| n.as_i64() != Some(epoch))
        {
            return Err(Error::new(
                ErrorCode::StaleAssignment,
                "project manager changed",
            ));
        }
        let anchor =
            remote_managers::team_anchor(conn, &agent.project)?.map(|(id, _)| format_agent_id(id));
        if anchor.as_ref() == Some(&agent.id)
            || (anchor
                .or_else(|| manager.map(format_agent_id))
                .is_some_and(|manager| agent.root != manager)
                && !project_transfer::successor_launch(conn, principal, verb, id, args, agent)?)
        {
            return Err(Error::new(
                ErrorCode::AssignmentOccupied,
                "startup requires the current manager's team",
            ));
        }
    }
    let Some(caller) = caller else { return Ok(()) };
    let caller_project = (!caller.chat).then_some(caller.project.as_str());
    let repository = (verb == "git.integrate")
        .then(|| args["repository"].as_str())
        .flatten();
    for project in [caller_project, target_project, repository]
        .into_iter()
        .flatten()
    {
        let Some((manager, generation, _)) = load_row(conn, project)? else {
            continue;
        };
        hierarchy::parse_caller(conn, principal)?;
        if !assignment_team_member(conn, &caller, project, manager.zip(generation))?
            || target
                .as_ref()
                .is_some_and(|a| a.project != project || a.root != caller.root)
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "controlling a managed project requires the current assignment",
            ));
        }
    }
    Ok(())
}

pub(super) fn check_dispatch(conn: &Connection, record: &CommandRecord) -> Result<()> {
    let command = &record.command;
    let args = &command.args;
    if args.get(MANAGER_LAUNCH_ARG).is_some()
        || args.get(core::api::SWITCH_PROJECT_REVISION_ARG).is_some()
    {
        let id = required_string(args, "registered_project")?;
        let project = projects::project_registration_tx(conn, &id)?
            .ok_or_else(|| Error::new(ErrorCode::StaleAssignment, "project was removed"))?;
        if args.get(MANAGER_LAUNCH_ARG).is_some()
            && !project
                .profiles
                .contains(&required_string(args, "profile")?)
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "launch profile is no longer approved",
            ));
        }
        if args.get(core::api::SWITCH_PROJECT_REVISION_ARG).is_some() {
            if args["workspace"] != project.checkout {
                return Err(Error::new(
                    ErrorCode::StaleAssignment,
                    "switch checkout changed",
                ));
            }
            if let Some(parent) = args["parent"].as_str() {
                project_transfer::require_no_intent(conn, &id)?;
                let assignment = read_assignment(conn, &id)?;
                if assignment.state != ProjectAssignmentState::Active
                    || !matches!(assignment.manager, Some(ProjectManagerIdentity::Local {agent,..}) if agent==parent)
                {
                    return Err(Error::new(
                        ErrorCode::StaleAssignment,
                        "continuation manager is no longer active",
                    ));
                }
            }
        } else if !db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM projects WHERE id=?1 AND start_command=?2)",
            params![id, command.id],
            |r| r.get::<_, bool>(0)
        )) {
            return Err(Error::new(
                ErrorCode::StaleAssignment,
                "manager launch was released",
            ));
        }
    }
    authorize(
        conn,
        &command.principal,
        &command.verb,
        &command.id,
        args,
        record.target,
    )
}

pub(super) fn authorize_coordination(
    conn: &Connection,
    principal: &str,
    target: Option<i64>,
) -> Result<()> {
    if !principal.starts_with("agent:") {
        return Ok(());
    }
    authorize(conn, principal, "coordination", "", &Value::Null, target)
}

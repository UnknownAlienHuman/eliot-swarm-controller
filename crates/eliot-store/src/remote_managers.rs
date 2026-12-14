//! Delegated authority and remote endpoints of the project transfer protocol.

use super::*;
use eliot_core::ErrorCode;
use eliot_core::{
    RemoteCallContext, RemoteManagerGrant,
    api::{
        ProjectAssignmentClaimRequest, ProjectAssignmentOutcome, ProjectAssignmentResult,
        ProjectManagerIdentity,
    },
};

pub(super) type Policy = Result<Vec<RemoteManagerGrant>>;

pub(super) fn is_remote(principal: &str) -> bool {
    principal.starts_with("remote:")
}

pub(super) fn configured_grant(
    policy: Option<&Policy>,
    instance: &str,
    revision: i64,
    project: &str,
) -> Result<RemoteManagerGrant> {
    grants(policy)?
        .iter()
        .find(|grant| {
            grant.instance == instance && grant.revision == revision && grant.project == project
        })
        .cloned()
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "remote manager grant does not authorize this project and revision",
            )
        })
}

fn grants(policy: Option<&Policy>) -> Result<&Vec<RemoteManagerGrant>> {
    policy
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "remote manager grants are unavailable",
            )
        })?
        .as_ref()
        .map_err(Clone::clone)
}

fn principal_grant(policy: Option<&Policy>, principal: &str) -> Result<RemoteManagerGrant> {
    let (instance, revision) = principal
        .strip_prefix("remote:")
        .and_then(|value| value.split_once(':'))
        .and_then(|(instance, revision)| Some((instance, revision.parse::<i64>().ok()?)))
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "invalid remote manager principal"))?;
    grants(policy)?
        .iter()
        .find(|grant| grant.instance == instance && grant.revision == revision)
        .cloned()
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "remote manager grant changed or was revoked",
            )
        })
}

// Recheck assignment custody for commands admitted by the former HTTP path.
pub(super) fn check_command(
    tx: &Transaction<'_>,
    policy: Option<&Policy>,
    principal: &str,
    verb: &str,
    target: Option<&str>,
    generation: Option<i64>,
    remote: Option<&RemoteCallContext>,
) -> Result<()> {
    if !is_remote(principal) {
        return Ok(());
    }
    if !matches!(verb, "send" | "interrupt" | "stop") {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "remote managers may send, interrupt, or stop",
        ));
    }
    let grant = principal_grant(policy, principal)?;
    let remote = remote.filter(|remote| {
        remote.identity.audience == grant.audience && remote.identity.subject == grant.subject
    });
    if remote.is_none() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "remote command has no matching verified identity",
        ));
    }
    let target = target.ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "remote command requires one exact Agent",
        )
    })?;
    let agent = member(tx, &grant, target)?;
    if !projects::project_registration_tx(tx, &grant.project)?
        .is_some_and(|registration| registration.actions.iter().any(|action| action == verb))
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project policy does not approve this remote command",
        ));
    }
    if generation != Some(agent.generation) || agent.is_terminal() {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "remote command requires the live Agent generation",
        ));
    }
    project_transfer::require_no_intent(tx, &grant.project)
}

fn identity(grant: &RemoteManagerGrant) -> ProjectManagerIdentity {
    ProjectManagerIdentity::Remote {
        instance: grant.instance.clone(),
        grant_revision: grant.revision,
    }
}

fn member(conn: &Connection, grant: &RemoteManagerGrant, target: &str) -> Result<Agent> {
    let current = project_assignment::read_assignment(conn, &grant.project)?;
    if current.manager.as_ref() != Some(&identity(grant))
        || projects::project_registration_tx(conn, &grant.project)?.is_none()
    {
        return Err(Error::new(
            ErrorCode::StaleAssignment,
            "remote manager is no longer assigned to the project",
        ));
    }
    let anchor = team_anchor(conn, &grant.project)?.map(|(num, _)| format_agent_id(num));
    load_agent_by_num(conn, parse_agent_id(target)?)?
        .filter(|agent| {
            agent.project == grant.project
                && !agent.chat
                && !agent.observe_only
                && anchor
                    .as_ref()
                    .is_none_or(|root| &agent.root == root && &agent.id != root)
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "Agent is outside the remote manager's team",
            )
        })
}

pub(super) fn team_anchor(conn: &Connection, project: &str) -> Result<Option<(i64, i64)>> {
    conn.query_row(
        "SELECT remote_anchor, remote_anchor_generation FROM project_assignments
         WHERE project=?1 AND remote_anchor IS NOT NULL",
        [project],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
    .map_err(sql_error!())
}

pub(super) fn write_remote_assignment(
    tx: &Transaction<'_>,
    current: &core::api::ProjectAssignment,
    grant: &RemoteManagerGrant,
    anchor: Option<(i64, i64)>,
) -> Result<()> {
    let (anchor, generation) = anchor.unzip();
    db!(project_assignment::write_remote_project_assignment_tx(
        tx,
        project_assignment::RemoteProjectAssignment {
            project: &current.project,
            epoch: project_assignment::next_epoch(current.epoch)?,
            revision: project_assignment::next_epoch(current.revision)?,
            remote_manager: encode_json(&identity(grant))?,
            remote_anchor: anchor,
            remote_anchor_generation: generation,
        },
    ));
    Ok(())
}

impl Store {
    pub fn set_remote_manager_policy(
        &mut self,
        policy: Option<std::sync::Arc<Result<Vec<RemoteManagerGrant>>>>,
    ) {
        self.remote_manager_policy = policy;
    }

    pub fn claim_remote_project_manager(
        &mut self,
        principal: &str,
        request: &ProjectAssignmentClaimRequest,
        now: i64,
    ) -> Result<Change<ProjectAssignmentResult>> {
        request.validate()?;
        let Some(ProjectManagerIdentity::Remote {
            instance,
            grant_revision,
        }) = &request.manager
        else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "remote claim requires an explicit manager identity",
            ));
        };
        let expected = request.expected_revision.ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "remote claim requires the current assignment revision",
            )
        })?;
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote manager assignment requires the Owner",
            ));
        }
        let load = self.remote_manager_policy.clone();
        let write = project_assignment::AssignmentWrite::new(
            &request.id,
            "project.assignment.claim",
            principal,
            request,
            now,
        )?;
        self.change_project_assignment(write, |tx| {
            let grant =
                configured_grant(load.as_deref(), instance, *grant_revision, &request.project)?;
            projects::project_registration_tx(tx, &request.project)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "project registration was not found")
            })?;
            project_transfer::require_no_intent(tx, &request.project)?;
            let current = project_assignment::read_assignment(tx, &request.project)?;
            if current.revision != expected {
                return Err(Error::new(
                    ErrorCode::StaleAssignment,
                    "project assignment revision changed",
                ));
            }
            let (assignment, outcome) = if current.manager.is_some() {
                (current, ProjectAssignmentOutcome::Occupied)
            } else {
                if !organization::retained_root_writers(tx, &request.project, None, 1)?.is_empty() {
                    return Err(Error::new(
                        ErrorCode::LegacyProjectWriters,
                        "retained native writers require an Owner transfer",
                    ));
                }
                write_remote_assignment(tx, &current, &grant, None)?;
                (
                    project_assignment::read_assignment(tx, &request.project)?,
                    ProjectAssignmentOutcome::Claimed,
                )
            };
            Ok((
                ProjectAssignmentResult {
                    assignment,
                    outcome,
                    command_id: None,
                },
                Vec::new(),
            ))
        })
    }
}

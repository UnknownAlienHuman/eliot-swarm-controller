use super::args::{ProjectAssignmentCommand, ProjectTransferArgs, ProjectTransferCommand};
use super::support::{Failure, mutation_id, parse_goal_json, print_value, validate_no_policy};
use eliot_core::api::{
    PROJECT_TRANSFER_METHOD, ProjectAssignment, ProjectAssignmentClaimRequest,
    ProjectAssignmentGetRequest, ProjectAssignmentLaunchRequest, ProjectAssignmentOutcome,
    ProjectAssignmentReleaseRequest, ProjectAssignmentResult, ProjectAssignmentUsageRequest,
    ProjectAssignmentUsageResponse, ProjectManagerIdentity, ProjectTransferAction,
    ProjectTransferOutcome, ProjectTransferRequest, ProjectTransferResult,
};
use std::path::Path;

pub(super) async fn run(
    command: ProjectAssignmentCommand,
    data_dir: &Path,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let response: ProjectAssignmentResult = match command {
        ProjectAssignmentCommand::Get { project } => {
            let request = ProjectAssignmentGetRequest { project };
            let assignment: ProjectAssignment =
                crate::cli::support::call_typed(data_dir, "project.assignment.get", &request)
                    .await
                    .map_err(Failure::for_read)?;
            print_value(&serde_json::json!(assignment), json_output);
            return Ok(0);
        }
        ProjectAssignmentCommand::Usage {
            project,
            epoch,
            after,
        } => {
            let request = ProjectAssignmentUsageRequest {
                project,
                epoch,
                after,
            };
            request.validate().map_err(Failure::for_read)?;
            let response: ProjectAssignmentUsageResponse =
                crate::cli::support::call_typed(data_dir, "project.assignment.usage", &request)
                    .await
                    .map_err(Failure::for_read)?;
            request
                .validate_response(&response)
                .map_err(Failure::for_read)?;
            print_value(&serde_json::json!(response), json_output);
            return Ok(0);
        }
        ProjectAssignmentCommand::Claim {
            project,
            agent,
            generation,
            revision,
            remote,
            grant_revision,
        } => {
            let request = ProjectAssignmentClaimRequest {
                expected_revision: revision,
                id: mutation_id(id)?,
                project,
                manager: agent
                    .zip(generation)
                    .map(|(agent, generation)| ProjectManagerIdentity::Local { agent, generation })
                    .or_else(|| {
                        remote
                            .zip(grant_revision)
                            .map(
                                |(instance, grant_revision)| ProjectManagerIdentity::Remote {
                                    instance,
                                    grant_revision,
                                },
                            )
                    }),
            };
            call(data_dir, "project.assignment.claim", &request).await?
        }
        ProjectAssignmentCommand::Launch {
            project,
            profile,
            task_authority,
            read_decisions,
            adopt_worktree,
            no_policy,
            goal_json,
        } => {
            let no_policy = validate_no_policy(no_policy)?;
            let goal = parse_goal_json(goal_json)?;
            let request = ProjectAssignmentLaunchRequest {
                id: mutation_id(id)?,
                project,
                profile,
                task_authority,
                read_decisions,
                adopt_worktree,
                no_policy,
                goal,
            };
            call(data_dir, "project.assignment.launch", &request).await?
        }
        ProjectAssignmentCommand::Release { project, epoch } => {
            let request = ProjectAssignmentReleaseRequest {
                id: mutation_id(id)?,
                project,
                expected_epoch: epoch,
            };
            call(data_dir, "project.assignment.release", &request).await?
        }
    };
    print_value(&serde_json::json!(response), json_output);
    Ok(match response.outcome {
        ProjectAssignmentOutcome::Claimed
        | ProjectAssignmentOutcome::LaunchAdmitted
        | ProjectAssignmentOutcome::Released => 0,
        ProjectAssignmentOutcome::Occupied
        | ProjectAssignmentOutcome::StaleEpoch
        | ProjectAssignmentOutcome::Vacant
        | ProjectAssignmentOutcome::StartupUncertain => 3,
    })
}

pub(super) async fn transfer(
    args: ProjectTransferArgs,
    data_dir: &Path,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let action = match args.command {
        ProjectTransferCommand::Begin { saved_context } => {
            ProjectTransferAction::Begin { saved_context }
        }
        ProjectTransferCommand::Launch {
            intent,
            profile,
            task_authority,
            read_decisions,
        } => ProjectTransferAction::Launch {
            intent,
            profile,
            task_authority,
            read_decisions,
        },
        ProjectTransferCommand::Commit {
            intent,
            destination,
            generation,
            remote,
            grant_revision,
            task_command,
            commands,
        } => ProjectTransferAction::Commit {
            intent,
            destination: destination
                .zip(generation)
                .map(|(agent, generation)| ProjectManagerIdentity::Local { agent, generation })
                .or_else(|| {
                    remote
                        .zip(grant_revision)
                        .map(
                            |(instance, grant_revision)| ProjectManagerIdentity::Remote {
                                instance,
                                grant_revision,
                            },
                        )
                })
                .ok_or_else(|| Failure::new(2, "transfer requires a destination manager"))?,
            task_command,
            commands,
        },
        ProjectTransferCommand::Cancel { intent } => ProjectTransferAction::Cancel { intent },
    };
    let request = ProjectTransferRequest {
        id: mutation_id(id)?,
        project: args.project,
        expected_revision: args.revision,
        action,
    };
    request.validate().map_err(Failure::for_mutation)?;
    let response: ProjectTransferResult =
        crate::cli::support::call_typed(data_dir, PROJECT_TRANSFER_METHOD, &request)
            .await
            .map_err(Failure::for_mutation)?;
    if response.id != request.id || response.assignment.project != request.project {
        return Err(Failure::new(
            4,
            "project.transfer response does not match the request",
        ));
    }
    print_value(&serde_json::json!(response), json_output);
    Ok(match response.outcome {
        ProjectTransferOutcome::Blocked | ProjectTransferOutcome::WaitingCapacity => 3,
        _ => 0,
    })
}

async fn call(
    data_dir: &Path,
    method: &str,
    request: &impl serde::Serialize,
) -> Result<ProjectAssignmentResult, Failure> {
    crate::cli::support::call_typed(data_dir, method, request)
        .await
        .map_err(Failure::for_mutation)
}

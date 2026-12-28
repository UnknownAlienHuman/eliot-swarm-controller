//! Owner-state commands: provider and project.
use super::args::{
    ProjectArgs, ProjectCommand, ProjectDecisionArgs, ProjectDecisionCommand, ProjectShowArgs,
    ProviderArgs, ProviderClearHoldArgs, ProviderCommand, ProviderHoldsArgs,
};
use super::support::{
    Failure, mutate_and_print, mutation_id, print_value, print_value_or_human, read_and_print,
};
use eliot_core::api::{
    MAX_PROJECT_OWNER_WORDS_BYTES, ProjectOverviewRequest, ProjectOverviewResponse,
    ProjectOwnerDecisionEdit, ProjectOwnerDecisionGet, ProjectOwnerDecisionsCurrent,
    ProjectRegistrationView, ProviderClearHoldRequest, ProviderCorrectiveEvidence,
    ProviderHoldsRequest,
    discovery::{ProjectGetRequest, ProjectListViewRequest},
};
use serde_json::{Value, json};
use std::path::PathBuf;

pub(crate) async fn run_provider(
    ProviderArgs { command }: ProviderArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        ProviderCommand::Holds(ProviderHoldsArgs { after, limit }) => {
            let request = ProviderHoldsRequest { after, limit };
            read_and_print!(&data_dir, json_output, request)
        }
        ProviderCommand::ClearHold(ProviderClearHoldArgs {
            scope,
            corrective_evidence,
            expected_probe_command,
        }) => {
            let corrective_evidence: ProviderCorrectiveEvidence =
                serde_json::from_value(Value::String(corrective_evidence))
                    .map_err(|_| Failure::new(2, "invalid provider corrective evidence"))?;
            let request = ProviderClearHoldRequest {
                id: mutation_id(id)?,
                scope,
                corrective_evidence,
                expected_probe_command,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
    }
}
pub(crate) async fn run_project(
    ProjectArgs { command }: ProjectArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        ProjectCommand::Move {
            project,
            checkout,
            revision,
            dry_run,
        } => {
            let request = eliot_core::api::discovery::ProjectMoveRequest {
                project,
                checkout,
                expected_revision: revision,
                dry_run,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        ProjectCommand::Transfer(args) => {
            super::project_assignment::transfer(args, &data_dir, json_output, id).await
        }
        ProjectCommand::Decision(ProjectDecisionArgs { command }) => match command {
            ProjectDecisionCommand::Get {
                project,
                decision_id,
                rev,
            } => {
                let request = ProjectOwnerDecisionGet {
                    project,
                    decision_id,
                    rev,
                };
                read_and_print!(&data_dir, json_output, request)
            }
            ProjectDecisionCommand::Current { project, after } => {
                let request = ProjectOwnerDecisionsCurrent { project, after };
                read_and_print!(&data_dir, json_output, request)
            }
            ProjectDecisionCommand::Edit {
                project,
                decision_id,
                registration_revision,
                expected_rev,
                document,
                words_file,
            } => {
                use std::io::Read as _;
                let file = std::fs::File::open(words_file)
                    .map_err(|_| Failure::new(2, "could not open Owner decision words file"))?;
                let mut bytes = Vec::new();
                file.take((MAX_PROJECT_OWNER_WORDS_BYTES + 1) as u64)
                    .read_to_end(&mut bytes)
                    .map_err(|_| Failure::new(2, "could not read Owner decision words file"))?;
                if bytes.len() > MAX_PROJECT_OWNER_WORDS_BYTES {
                    return Err(Failure::new(2, "Owner decision words file exceeds 16 KiB"));
                }
                let words = String::from_utf8(bytes)
                    .map_err(|_| Failure::new(2, "Owner decision file must contain UTF-8 text"))?;
                let request = ProjectOwnerDecisionEdit {
                    id: mutation_id(id)?,
                    project,
                    registration_revision,
                    decision_id,
                    expected_rev,
                    document,
                    words,
                };
                mutate_and_print!(&data_dir, json_output, request)
            }
        },
        ProjectCommand::Assignment(args) => {
            super::project_assignment::run(args.command, &data_dir, json_output, id).await
        }
        ProjectCommand::Broadcast { project, text, .. } => {
            let text = super::support::required_text(text)?;
            super::project_broadcast::run(project, text, &data_dir, json_output, id).await
        }
        ProjectCommand::List => {
            let response = eliot_client::client_call(
                &data_dir,
                "project.list",
                json!(ProjectListViewRequest::default()),
            )
            .await
            .map_err(Failure::for_read)?;
            let projects: Vec<ProjectRegistrationView> = serde::Deserialize::deserialize(&response)
                .map_err(|_| Failure::new(4, "project.list response is invalid"))?;
            for project in &projects {
                project
                    .validate()
                    .map_err(|_| Failure::new(4, "project.list response is invalid"))?;
            }
            print_value(&response, json_output);
            Ok(0)
        }
        ProjectCommand::Overview { project, after } => {
            let request = ProjectOverviewRequest { project, after };
            request
                .validate()
                .map_err(|error| Failure::from_core(error, true))?;
            let response: ProjectOverviewResponse =
                crate::cli::support::call_typed(&data_dir, "project.overview", &request)
                    .await
                    .map_err(|error| Failure::from_core(error, false))?;
            request
                .validate_response(&response)
                .map_err(|_| Failure::new(4, "project.overview response is invalid"))?;
            let value = serde_json::to_value(response)
                .map_err(|_| Failure::new(4, "project.overview response is invalid"))?;
            print_value(&value, json_output);
            Ok(0)
        }
        ProjectCommand::Show(ProjectShowArgs { id }) => {
            let request = ProjectGetRequest {
                id,
                include_git_state: false,
            };
            let response: ProjectRegistrationView =
                crate::cli::support::call_typed(&data_dir, "project.get", &request)
                    .await
                    .map_err(Failure::for_read)?;
            if response.id != request.id || response.validate().is_err() {
                return Err(Failure::new(4, "project.get response is invalid"));
            }
            let value = serde_json::to_value(&response)
                .map_err(|_| Failure::new(4, "project.get response is invalid"))?;
            print_value_or_human(&value, json_output, || {
                let repository = response.origin.as_deref().unwrap_or("unknown repository");
                outln!("Project {} ({repository})", response.id);
                outln!("Checkout: {}", response.checkout);
                outln!(
                    "Profiles: {}",
                    if response.profiles.is_empty() {
                        "none".to_owned()
                    } else {
                        response.profiles.join(", ")
                    }
                );
                outln!(
                    "Actions: {}",
                    if response.actions.is_empty() {
                        "none".to_owned()
                    } else {
                        response.actions.join(", ")
                    }
                );
                outln!("Revision: {}", response.revision);
                outln!(
                    "policy applied to {} of {} Agents in the last 24 h",
                    response.policy_usage.applied,
                    response.policy_usage.total
                );
                if !response.policy_usage.opt_outs.is_empty() {
                    outln!(
                        "Policy opt-outs (showing {} of {})",
                        response.policy_usage.opt_outs.len(),
                        response.policy_usage.opted_out
                    );
                    for opt_out in &response.policy_usage.opt_outs {
                        outln!("  {}: {}", opt_out.agent, opt_out.reason);
                    }
                }
                if !response.checkouts.is_empty() {
                    outln!("Registered checkouts: {}", response.checkouts.len());
                    for checkout in &response.checkouts {
                        let branch = checkout.branch.as_deref().unwrap_or("detached");
                        outln!(
                            "  {}{} ({branch})",
                            checkout.path,
                            if checkout.main { " (main)" } else { "" }
                        );
                    }
                }
            });
            Ok(0)
        }
    }
}

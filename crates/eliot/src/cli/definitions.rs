//! CLI access to the accepted routing and workflow definitions.
use std::{fs::File, io::Read, path::Path};

use eliot_core::api::{
    RouteQualification, RouteQualifyRequest, RoutesDefinition, RoutesEditRequest, RoutesGetRequest,
    RoutesGetResponse, RoutesQualificationRequest, RoutesQualificationResponse, WorkflowDefinition,
    WorkflowEditRequest, WorkflowGetRequest, WorkflowGetResponse,
};

use super::{
    args::{DefinitionsArgs, DefinitionsCommand, RoutesArgs, RoutesCommand},
    support::{Failure, mutation_id, print_value},
};

const MAX_DEFINITION_BYTES: usize = 128 * 1024;

pub(crate) async fn run_routes(
    args: RoutesArgs,
    data_dir: impl AsRef<Path>,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match args.command {
        RoutesCommand::Definition(DefinitionsCommand::Get) => {
            let request = RoutesGetRequest::default();
            let response: RoutesGetResponse =
                crate::cli::support::call_typed(data_dir.as_ref(), "routes.get", &request)
                    .await
                    .map_err(Failure::for_read)?;
            if json_output {
                print_value(
                    &serde_json::to_value(&response)
                        .map_err(|_| Failure::new(4, "invalid routes response"))?,
                    json_output,
                );
            } else {
                super::render::multiline(&routes_toml_text(&response)?, false);
            }
        }
        RoutesCommand::Definition(DefinitionsCommand::Edit { file, expected_rev }) => {
            let definition = RoutesDefinition::from_toml(&read_toml(&file)?)
                .map_err(|error| Failure::new(2, error.to_string()))?;
            let request = RoutesEditRequest {
                id: mutation_id(id)?,
                expected_rev,
                definition,
            };
            let response: RoutesGetResponse =
                crate::cli::support::call_typed(data_dir.as_ref(), "routes.edit", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid routes response"))?,
                json_output,
            );
        }
        RoutesCommand::Qualification => {
            let request = RoutesQualificationRequest::default();
            let response: RoutesQualificationResponse = crate::cli::support::call_typed(
                data_dir.as_ref(),
                "routes.qualification",
                &request,
            )
            .await
            .map_err(Failure::for_read)?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid qualification response"))?,
                json_output,
            );
        }
        RoutesCommand::Qualify { route_id } => {
            let request = RouteQualifyRequest {
                id: mutation_id(id)?,
                route_id,
            };
            let response: RouteQualification =
                crate::cli::support::call_typed(data_dir.as_ref(), "routes.qualify", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid qualification response"))?,
                json_output,
            );
        }
    }
    Ok(0)
}

pub(crate) async fn run_workflow(
    args: DefinitionsArgs,
    data_dir: impl AsRef<Path>,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match args.command {
        DefinitionsCommand::Get => {
            let request = WorkflowGetRequest::default();
            let response: WorkflowGetResponse =
                crate::cli::support::call_typed(data_dir.as_ref(), "workflow.get", &request)
                    .await
                    .map_err(Failure::for_read)?;
            if json_output {
                print_value(
                    &serde_json::to_value(&response)
                        .map_err(|_| Failure::new(4, "invalid workflow response"))?,
                    json_output,
                );
            } else {
                super::render::multiline(&workflow_toml_text(&response)?, false);
            }
        }
        DefinitionsCommand::Edit { file, expected_rev } => {
            let definition = WorkflowDefinition::from_toml(&read_toml(&file)?)
                .map_err(|error| Failure::new(2, error.to_string()))?;
            let request = WorkflowEditRequest {
                id: mutation_id(id)?,
                expected_rev,
                definition,
            };
            let response: WorkflowGetResponse =
                crate::cli::support::call_typed(data_dir.as_ref(), "workflow.edit", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid workflow response"))?,
                json_output,
            );
        }
    }
    Ok(0)
}

fn routes_toml_text(response: &RoutesGetResponse) -> Result<String, Failure> {
    let mut text = format!("# --expected-rev {}\n", response.routes_rev);
    if let Some(definition) = &response.definition {
        text.push_str(
            &definition
                .to_toml()
                .map_err(|_| Failure::new(4, "invalid routes response"))?,
        );
    }
    Ok(text)
}

fn workflow_toml_text(response: &WorkflowGetResponse) -> Result<String, Failure> {
    let mut text = format!("# --expected-rev {}\n", response.workflow_rev);
    if let Some(definition) = &response.definition {
        text.push_str(
            &definition
                .to_toml()
                .map_err(|_| Failure::new(4, "invalid workflow response"))?,
        );
    }
    Ok(text)
}

fn read_toml(path: &Path) -> Result<String, Failure> {
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|file| {
            file.take((MAX_DEFINITION_BYTES + 1) as u64)
                .read_to_end(&mut bytes)
        })
        .map_err(|error| Failure::new(2, format!("read definition TOML: {error}")))?;
    if bytes.len() > MAX_DEFINITION_BYTES {
        return Err(Failure::new(2, "definition TOML exceeds 128 KiB"));
    }
    String::from_utf8(bytes).map_err(|_| Failure::new(2, "definition TOML is not UTF-8"))
}

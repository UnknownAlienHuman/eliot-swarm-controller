//! CLI access to the accepted routing and workflow definitions.
use std::{fs::File, io::Read, path::Path};

use eliot_core::api::{ConfigEditRequest, ConfigGetRequest, ConfigGetResponse, ExtensionConfig};
use eliot_core::api::{
    RouteQualification, RouteQualifyRequest, RoutesDefinition, RoutesEditRequest, RoutesGetRequest,
    RoutesGetResponse, RoutesQualificationRequest, RoutesQualificationResponse,
    TaskMutationResponse, TriggerFolderIntakeRequest, TriggersDefinition, TriggersEditRequest,
    TriggersEditResponse, TriggersGetRequest, TriggersGetResponse, WorkflowDefinition,
    WorkflowEditRequest, WorkflowGetRequest, WorkflowGetResponse,
};
use eliot_core::{Error, ErrorCode};

use super::{
    args::{
        DefinitionsArgs, DefinitionsCommand, RoutesArgs, RoutesCommand, TriggersArgs,
        TriggersCommand,
    },
    support::{Failure, load_text, mutation_id, print_value},
};

const MAX_DEFINITION_BYTES: usize = 128 * 1024;

pub(crate) async fn run_config(
    args: DefinitionsArgs,
    data_dir: impl AsRef<Path>,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let response: ConfigGetResponse = match args.command {
        DefinitionsCommand::Get => {
            crate::cli::support::call_typed(data_dir.as_ref(), "config.get", &ConfigGetRequest {})
                .await
                .map_err(Failure::for_read)?
        }
        DefinitionsCommand::Edit { file, expected_rev } => {
            let request = ConfigEditRequest {
                definition: ExtensionConfig::from_toml(&read_toml(&file)?)
                    .map_err(Failure::for_mutation)?,
                id: mutation_id(id)?,
                expected_rev,
            };
            let response: ConfigGetResponse =
                crate::cli::support::call_typed(data_dir.as_ref(), "config.edit", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            if request.expected_rev.checked_add(1) != Some(response.config_rev)
                || request.definition != response.definition
            {
                return Err(Failure::new(
                    4,
                    "config edit response does not match its request",
                ));
            }
            response
        }
    };
    if json_output {
        print_value(
            &serde_json::to_value(response)
                .map_err(|_| Failure::new(4, "invalid config response"))?,
            true,
        );
    } else {
        let source = response
            .definition
            .to_toml()
            .map_err(Failure::invalid_response)?;
        super::render::multiline(
            &format!("# --expected-rev {}\n{source}", response.config_rev),
            false,
        );
    }
    Ok(0)
}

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

pub(crate) async fn run_triggers(
    args: TriggersArgs,
    data_dir: impl AsRef<Path>,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match args.command {
        TriggersCommand::Get => {
            let request = TriggersGetRequest {};
            let response: TriggersGetResponse =
                crate::cli::support::call_typed(data_dir.as_ref(), "triggers.get", &request)
                    .await
                    .map_err(Failure::for_read)?;
            if json_output {
                print_value(
                    &serde_json::to_value(&response)
                        .map_err(|_| Failure::new(4, "invalid triggers response"))?,
                    true,
                );
            } else {
                let mut text = format!("# --expected-rev {}\n", response.triggers_rev);
                if let Some(definition) = &response.definition {
                    text.push_str(
                        &definition
                            .to_toml()
                            .map_err(|_| Failure::new(4, "invalid triggers response"))?,
                    );
                }
                text.push_str(&format!(
                    "\n# checkpoints: {}\n",
                    response.checkpoints.len()
                ));
                for checkpoint in response.checkpoints {
                    text.push_str(&format!(
                        "# {} rev={} cursor={} pending={} disabled={}\n",
                        checkpoint.trigger_id,
                        checkpoint.revision,
                        checkpoint.cursor,
                        checkpoint
                            .pending
                            .as_ref()
                            .map_or("none", |p| p.id.as_str()),
                        checkpoint.disabled_reason.as_deref().unwrap_or("none")
                    ));
                }
                super::render::multiline(&text, false);
            }
        }
        TriggersCommand::Edit {
            file,
            inline,
            expected_rev,
        } => {
            let source = if let Some(inline) = inline {
                inline
            } else {
                read_toml(file.as_deref().expect("clap requires FILE or --inline"))?
            };
            let directory = file
                .as_deref()
                .and_then(Path::parent)
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let definition = TriggersDefinition::from_toml(&source, |template| {
                let path = directory.join(template);
                let raw = load_text(None, Some(&path))
                    .map_err(|error| Error::new(ErrorCode::Invalid, error.message))?
                    .ok_or_else(|| Error::new(ErrorCode::Invalid, "trigger template is missing"))?;
                serde_json::from_str(&raw).map_err(|_| {
                    Error::new(
                        ErrorCode::Invalid,
                        "trigger template must contain TaskDefinition JSON",
                    )
                })
            })
            .map_err(|error| Failure::new(2, error.to_string()))?;
            let request = TriggersEditRequest {
                id: mutation_id(id)?,
                expected_rev,
                definition,
            };
            let response: TriggersEditResponse =
                crate::cli::support::call_typed(data_dir.as_ref(), "triggers.edit", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid triggers edit response"))?,
                json_output,
            );
        }
        TriggersCommand::FolderIntake {
            trigger,
            expected_rev,
            include,
        } => {
            let request = TriggerFolderIntakeRequest {
                id: mutation_id(id)?,
                trigger_id: trigger,
                expected_rev,
                include,
            };
            request.validate().map_err(Failure::for_mutation)?;
            let response: TaskMutationResponse = crate::cli::support::call_typed(
                data_dir.as_ref(),
                "triggers.folder_intake",
                &request,
            )
            .await
            .map_err(Failure::for_mutation)?;
            request
                .validate_response(&response)
                .map_err(Failure::invalid_response)?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid folder intake response"))?,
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

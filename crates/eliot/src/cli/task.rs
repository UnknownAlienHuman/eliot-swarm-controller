use super::{
    args::{TaskArgs, TaskCommand},
    support::{Failure, load_text, mutate_and_print, mutation_id, print_value, read_and_print},
};
use eliot_core::api::{
    TaskCreateRequest, TaskDefinition, TaskEditRequest, TaskGetRequest, TaskGetResponse,
    TaskListRequest, TaskListResponse, TaskMutationResponse,
};
use std::path::PathBuf;

fn definition(path: Option<PathBuf>, json: Option<String>) -> Result<TaskDefinition, Failure> {
    let input = load_text(json, path.as_deref())?
        .ok_or_else(|| Failure::new(2, "--definition or --definition-json is required"))?;
    serde_json::from_str(&input).map_err(|_| {
        Failure::new(
            2,
            "--definition must contain a valid TaskDefinition JSON object",
        )
    })
}

pub(crate) async fn run(
    args: TaskArgs,
    data_dir: PathBuf,
    json_output: bool,
    supplied_id: Option<String>,
) -> Result<u8, Failure> {
    let result = run_command(args, data_dir, json_output, supplied_id).await;
    result.map_err(|mut failure| {
        if matches!(
            failure.code.as_deref(),
            Some("id_conflict" | "id_expired" | "stale_revision" | "transition_not_allowed")
        ) {
            failure.exit_code = 3;
        }
        failure
    })
}

async fn run_command(
    args: TaskArgs,
    data_dir: PathBuf,
    json_output: bool,
    supplied_id: Option<String>,
) -> Result<u8, Failure> {
    let required_id = || {
        supplied_id
            .clone()
            .ok_or_else(|| Failure::new(2, "task mutations require --id"))
            .and_then(|id| mutation_id(Some(id)))
    };
    match args.command {
        TaskCommand::Create {
            definition: path,
            definition_json,
        } => {
            let request = TaskCreateRequest {
                id: required_id()?,
                definition: definition(path, definition_json)?,
            };
            mutate_and_print!(
                &data_dir,
                json_output,
                "task.create",
                request,
                TaskMutationResponse
            )
        }
        TaskCommand::Edit {
            task_id,
            expected_rev,
            definition: path,
            definition_json,
        } => {
            let request = TaskEditRequest {
                id: required_id()?,
                task_id,
                expected_rev,
                definition: definition(path, definition_json)?,
            };
            mutate_and_print!(
                &data_dir,
                json_output,
                "task.edit",
                request,
                TaskMutationResponse
            )
        }
        TaskCommand::List { limit, after } => {
            let request = TaskListRequest { limit, after };
            read_and_print!(
                &data_dir,
                json_output,
                "task.list",
                request,
                TaskListResponse
            )
        }
        TaskCommand::Get {
            task_id,
            section,
            rev,
            content_digest,
            offset,
        } => {
            let request = TaskGetRequest {
                task_id,
                section,
                rev,
                content_digest,
                offset,
            };
            read_and_print!(&data_dir, json_output, "task.get", request, TaskGetResponse)
        }
    }
}

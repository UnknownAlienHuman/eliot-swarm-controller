use super::{
    args::{BindingArgs, BindingCommand},
    support::{Failure, print_value, read_and_print},
};
use eliot_core::api::{
    BindingGetRequest, BindingGetResponse, BindingListRequest, BindingListResponse,
};
use std::path::PathBuf;

pub(crate) async fn run(
    args: BindingArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    match args.command {
        BindingCommand::List {
            agent,
            generation,
            limit,
            cursor,
        } => {
            let cursor = cursor
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| {
                    Failure::new(
                        2,
                        "--cursor must be the JSON object returned as next_cursor",
                    )
                })?;
            let request = BindingListRequest {
                agent,
                generation,
                limit,
                cursor,
            };
            read_and_print!(
                &data_dir,
                json_output,
                "binding.list",
                request,
                BindingListResponse
            )
        }
        BindingCommand::Get {
            agent,
            generation,
            task_command,
            section,
            revision,
            content_digest,
            offset,
        } => {
            let request = BindingGetRequest {
                agent,
                generation,
                task_command,
                section,
                revision,
                content_digest,
                offset,
            };
            read_and_print!(
                &data_dir,
                json_output,
                "binding.get",
                request,
                BindingGetResponse
            )
        }
    }
}

use super::support::{Failure, mutation_id, print_value_or_human};
use eliot_core::{api::ProjectBroadcastRequest, api::ProjectBroadcastResponse};
use std::path::Path;

pub(super) async fn run(
    project: String,
    text: String,
    data_dir: &Path,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let request = ProjectBroadcastRequest {
        id: mutation_id(id)?,
        project,
        text,
    };
    request.validate().map_err(Failure::for_mutation)?;
    let response: ProjectBroadcastResponse =
        crate::cli::support::call_typed(data_dir, "project.broadcast", &request)
            .await
            .map_err(Failure::for_mutation)?;
    request
        .validate_response(&response)
        .map_err(|_| Failure::new(4, "project.broadcast response is invalid"))?;
    let value = serde_json::to_value(&response)
        .map_err(|_| Failure::new(4, "project.broadcast response is unavailable"))?;
    print_value_or_human(&value, json_output, || {
        if response.recipients.is_empty() {
            outln!("No visible working Agents in project {}.", response.project);
        } else {
            outln!(
                "Queued soonest context for {} Agents in project {}",
                response.recipients.len(),
                response.project
            );
            for recipient in &response.recipients {
                outln!(
                    "{}  {} (turn {}, command {})",
                    recipient.agent,
                    recipient.state.as_str(),
                    recipient.turn_id,
                    recipient.command_id
                );
            }
        }
    });
    Ok(0)
}

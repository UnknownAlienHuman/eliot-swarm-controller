//! Headless chat and work organization commands (step 4a).
use super::args::{
    ChatAttachArgs, ChatCommand, ChatDetachArgs, ChatGroupArgs, ChatOrganizationArgs, ChatTagArgs,
};
use super::support::{Failure, mutate_checked, mutation_id, print_value, read_checked};
use eliot_core::api::{
    ArchivedFilter, ChatAttachRequest, ChatDetachRequest, ChatGroupRequest,
    ChatOrganizationRequest, ChatTagRequest, WaitTurnRef,
};
use std::path::Path;

pub(super) async fn run_chat(
    command: ChatCommand,
    data_dir: &Path,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        ChatCommand::Organization(ChatOrganizationArgs {
            project,
            after,
            archived,
        }) => {
            let request = ChatOrganizationRequest {
                project,
                after,
                archived: if archived {
                    ArchivedFilter::Include
                } else {
                    ArchivedFilter::Exclude
                },
                query: None,
            };
            let response = read_checked(data_dir, &request).await?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid organization response"))?,
                json_output,
            );
            Ok(0)
        }
        ChatCommand::Attach(ChatAttachArgs { agents, project }) => {
            let request = ChatAttachRequest {
                id: mutation_id(id)?,
                agents,
                project,
                expected_revision: None,
            };
            let response = mutate_checked(data_dir, &request).await?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid attach response"))?,
                json_output,
            );
            Ok(0)
        }
        ChatCommand::Detach(ChatDetachArgs { agents }) => {
            let request = ChatDetachRequest {
                id: mutation_id(id)?,
                agents,
                expected_revision: None,
            };
            let response = mutate_checked(data_dir, &request).await?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid detach response"))?,
                json_output,
            );
            Ok(0)
        }
        ChatCommand::Tag(ChatTagArgs {
            agents,
            tag,
            revision,
        }) => {
            let request = ChatTagRequest {
                id: mutation_id(id)?,
                agents,
                tags: tag,
                expected_revision: (!revision.is_empty()).then_some(revision),
            };
            let response = mutate_checked(data_dir, &request).await?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid tag response"))?,
                json_output,
            );
            Ok(0)
        }
        ChatCommand::Group(ChatGroupArgs {
            agent,
            generation,
            turn_id,
            revision,
            rule,
            replace_manual_tags,
        }) => {
            let request = ChatGroupRequest {
                id: mutation_id(id)?,
                source: WaitTurnRef::new(agent, generation, turn_id),
                expected_revision: revision,
                rules: rule,
                replace_manual_tags,
            };
            let response = mutate_checked(data_dir, &request).await?;
            print_value(
                &serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "invalid content grouping response"))?,
                json_output,
            );
            Ok(0)
        }
    }
}

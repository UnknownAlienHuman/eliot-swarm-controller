//! Bounded reads of allow-listed sections from pinned Git task commits.
use super::*;
use crate::common::OrJsonError;
use eliot_core::ErrorCode;
use eliot_core::api::{
    BindingGetRequest, MAX_TASK_SOURCES, TASK_RECORD_TEXT_PAGE_BYTES, TaskDefinition,
    TaskGetRequest, TaskGetResponse, TaskSnapshotManifest, TaskSnapshotOrigin, TaskSnapshotSource,
    TaskSummary, inference::sha256_hex, is_git_oid, task_definition_source_index,
    task_source_index,
};
use eliot_core::{ClaimBlocker, TaskAttempt};

const MAX_TASK_SECTION_BYTES: usize = 1024 * 1024;

pub(crate) fn read_task_definition_section(
    task: TaskSummary,
    (definition, history): (&TaskDefinition, Option<&eliot_store::TaskRequestHistory>),
    attempt: Option<TaskAttempt>,
    claim_blocker: Option<ClaimBlocker>,
    section_value: Option<Value>,
    request: &TaskGetRequest,
    policy: &SecretPolicy,
) -> Result<TaskGetResponse> {
    if request.rev.is_some_and(|rev| rev != task.rev) {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "The current Task revision changed",
        ));
    }
    let section = request.section.as_str();
    let text = match section {
        "task.md" | "detail" => {
            let mut brief = match render_task_definition(
                &task.task_id,
                task.rev,
                definition,
                history,
                policy,
            ) {
                Err(error) if error.code == ErrorCode::SecretInPayload => {
                    eliot_core::api::REDACTION_MARKER.to_owned()
                }
                result => result?,
            };
            if section == "detail"
                && let Some(Value::String(reason)) = section_value
            {
                brief.insert_str(0, &format!("Origin checkpoint: {reason}\n\n"));
            }
            brief
        }
        "request" => definition.source_request.clone(),
        "goal" => definition.goal.clone(),
        _ if task_definition_source_index(section).is_some() => {
            let source = task_definition_source_index(section)
                .and_then(|index| definition.required_sources.get(index))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "Task source is not in the current revision",
                    )
                })?;
            source.clone()
        }
        _ => {
            let mut value = match section {
                "definition" => serde_json::to_value(definition)
                    .or_json_error(ErrorCode::Internal, "Task definition encoding failed")?,
                "criteria" => serde_json::json!(definition.criteria),
                "scope" => serde_json::json!(definition.scope),
                "constraints" => serde_json::json!(definition.constraints),
                "checks" => serde_json::json!(definition.checks),
                "sources" => serde_json::json!(definition.required_sources),
                _ => section_value
                    .ok_or_else(|| Error::invalid_field("section", "Task definition section"))?,
            };
            mask_record(&mut value, policy);
            value.to_string()
        }
    };
    task_section_page(
        task,
        attempt,
        claim_blocker,
        policy.payload_text(&text),
        request,
    )
}

pub(crate) fn task_section_page(
    task: TaskSummary,
    attempt: Option<TaskAttempt>,
    claim_blocker: Option<ClaimBlocker>,
    text: &str,
    request: &TaskGetRequest,
) -> Result<TaskGetResponse> {
    let offset = request.offset.unwrap_or(0);
    let (text, next_offset, content_digest) =
        text_page(text, offset, request.content_digest.as_deref())?;
    Ok(TaskGetResponse {
        task,
        attempt,
        claim_blocker,
        detail: None,
        section: request.section.clone(),
        content_digest,
        offset,
        text,
        next_offset,
    })
}

pub(crate) async fn read_task_record_section(
    data_root: &Path,
    task_ref: &str,
    request: &BindingGetRequest,
    policy: &SecretPolicy,
) -> Result<(String, Option<usize>, String, String)> {
    let section = &request.section;
    let offset = request.offset.unwrap_or(0);
    let git = GitProbe::new()?;
    let root = crate::work_truth_repo::existing(data_root).await?;
    let deadline = Instant::now() + GIT_TIME;
    let _read_lane = crate::work_truth_repo::read_lane(deadline).await?;
    let commit = task_commit(&git, &root, task_ref, deadline)
        .await
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unavailable,
                "bound Git task record is unreadable",
            )
        })?;
    if request
        .revision
        .as_ref()
        .is_some_and(|expected| expected != &commit)
    {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Git task record revision changed",
        ));
    }
    let text = if section == "manifest" || task_source_index(section).is_some() {
        let files = task_inputs::entries(&git, &root, &commit, deadline).await?;
        let mut sources = Vec::new();
        if let Some((_, kind, tree, _)) = files.iter().find(|(_, _, _, name)| name == "sources") {
            if kind != "tree" || !is_git_oid(tree) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "saved task sources are not a Git tree",
                ));
            }
            sources = task_inputs::entries(&git, &root, tree, deadline).await?;
            if sources.len() > MAX_TASK_SOURCES
                || sources.iter().any(|(mode, kind, oid, name)| {
                    mode != "100644"
                        || kind != "blob"
                        || !is_git_oid(oid)
                        || name.is_empty()
                        || name.chars().any(char::is_control)
                })
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "saved task sources exceed their inventory bounds",
                ));
            }
        }
        if let Some(index) = task_source_index(section) {
            let (_, _, oid, _) = sources.get(index).ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "saved task source is not in this revision",
                )
            })?;
            read_blob(&git, &root, oid, deadline).await?
        } else {
            let inputs = task_inputs::read_inputs(&git, &root, &commit, deadline).await?;
            let referenced = if files.iter().any(|(_, _, _, name)| name == "card.json") {
                let card: Value = serde_json::from_str(
                    &read_blob(&git, &root, &format!("{commit}:card.json"), deadline).await?,
                )
                .map_err(|_| {
                    Error::new(ErrorCode::SourceIntegrity, "saved task card is malformed")
                })?;
                card.get("referenced_files")
                    .and_then(Value::as_array)
                    .map(|files| {
                        files
                            .iter()
                            .filter(|file| {
                                file["captured"]
                                    .as_str()
                                    .and_then(|path| path.strip_prefix("sources/"))
                                    .is_none_or(|saved| {
                                        !sources.iter().any(|(_, _, _, name)| name == saved)
                                    })
                            })
                            .count()
                    })
            } else {
                None
            };
            let omitted = inputs
                .omitted
                .values()
                .copied()
                .fold(
                    inputs.compacted.map_or(0, |omissions| omissions.count),
                    usize::saturating_add,
                )
                .max(inputs.compacted_omissions);
            let manifest = TaskSnapshotManifest {
                correction_history_incomplete: inputs.history_incomplete
                    || inputs.original.is_none()
                    || omitted > 0,
                correction_history_unresolved: inputs.history_unresolved,
                corrections_retained: inputs.corrections.len(),
                corrections_omitted_at_least: omitted,
                task_saved: files
                    .iter()
                    .any(|(_, kind, _, name)| kind == "blob" && name == "task.md"),
                instructions_saved: files
                    .iter()
                    .any(|(_, kind, _, name)| kind == "blob" && name == "instructions.json"),
                original: inputs.original.map(|origin| TaskSnapshotOrigin {
                    command_id: origin.command_id,
                    agent: origin.source,
                    generation: origin.generation,
                    principal: origin.principal,
                    verb: origin.verb,
                    state: origin.state,
                }),
                references_without_saved_content: referenced,
                sources: sources
                    .iter()
                    .enumerate()
                    .map(|(index, (_, _, _, name))| TaskSnapshotSource {
                        section: format!("source:{index}"),
                        name: name.clone(),
                    })
                    .collect(),
            };
            let mut rendered = serde_json::to_value(&manifest)
                .map_err(|_| Error::new(ErrorCode::Internal, "task manifest encoding failed"))?;
            mask_record(&mut rendered, policy);
            rendered.to_string()
        }
    } else {
        let spec = format!("{commit}:{section}");
        read_blob(&git, &root, &spec, deadline).await?
    };
    if task_commit(&git, &root, task_ref, deadline)
        .await
        .as_deref()
        != Some(commit.as_str())
    {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Git task record moved during read",
        ));
    }
    let (text, next, digest) = text_page(
        policy.payload_text(&text),
        offset,
        request.content_digest.as_deref(),
    )?;
    Ok((text, next, commit, digest))
}

fn text_page(
    text: &str,
    offset: usize,
    expected_digest: Option<&str>,
) -> Result<(String, Option<usize>, String)> {
    if text.len() > MAX_TASK_SECTION_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "rendered task section exceeds the read limit",
        ));
    }
    let digest = sha256_hex(text.as_bytes());
    if expected_digest.is_some_and(|expected| expected != digest) {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "rendered task section changed",
        ));
    }
    if offset > text.len() || !text.is_char_boundary(offset) {
        return Err(Error::invalid_field(
            "params.offset",
            "UTF-8 text page offset",
        ));
    }
    let mut end = offset
        .saturating_add(TASK_RECORD_TEXT_PAGE_BYTES)
        .min(text.len());
    while end > offset && !text.is_char_boundary(end) {
        end -= 1;
    }
    let next = (end < text.len()).then_some(end);
    Ok((text[offset..end].to_owned(), next, digest))
}

async fn read_blob(git: &GitProbe, root: &Path, spec: &str, deadline: Instant) -> Result<String> {
    let size = git
        .workspace_command(root, &["cat-file", "-s", spec], deadline)
        .await?;
    if size.code != 0 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "saved task entry is unreadable",
        ));
    }
    let size = std::str::from_utf8(&size.stdout)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "saved task entry size is invalid",
            )
        })?;
    if size > MAX_TASK_SECTION_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "saved task section exceeds the read limit",
        ));
    }
    let output = git
        .workspace_command(root, &["cat-file", "blob", spec], deadline)
        .await?;
    if output.code != 0 || output.stdout.len() != size {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "saved task entry is unreadable",
        ));
    }
    String::from_utf8(output.stdout).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "saved task entry is not valid UTF-8",
        )
    })
}

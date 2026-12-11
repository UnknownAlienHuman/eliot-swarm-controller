//! Shared preparation of a field edit before either frontend dispatches it.

use eliot_client::{CheckedCallError, CheckedReplyShape, client_call_checked};
use eliot_core::api::discovery::Checked;
use eliot_core::api::{
    MAX_TASK_DEFINITION_BYTES, REDACTION_MARKER, TASK_FIELD_EDIT_REPLAY, TaskDefinition,
    TaskEditGetRequest, TaskEditRequest, TaskFieldEditIntent, TaskGetRequest, TaskMutationResponse,
    inference::sha256_hex,
};
use eliot_core::{Error, ErrorCode};
use std::path::Path;

pub(crate) use eliot_core::api::TaskFieldEdits;

/// A field edit ready to submit, or the original outcome when its
/// mutation id was already admitted for this task.
pub(crate) enum TaskFieldEditPreparation {
    Submit(TaskEditRequest),
    Replayed(TaskMutationResponse),
}

pub(crate) async fn prepare_task_field_edit(
    data_dir: &Path,
    id: String,
    task_id: String,
    expected_rev: Option<i64>,
    fields: TaskFieldEdits,
) -> eliot_core::Result<TaskFieldEditPreparation> {
    let intent = TaskFieldEditIntent {
        expected_rev,
        fields,
    };
    // Read exact intent before rebuilding on a newer definition. A denied
    // Owner-only read lets the existing Agent caller use the raw edit path.
    let owner_read = match read_task_field_receipt(data_dir, &id, &task_id, &intent).await {
        Ok(response) => return Ok(TaskFieldEditPreparation::Replayed(response)),
        Err(error) if error.code == ErrorCode::NotFound => true,
        Err(error) if error.code == ErrorCode::NotAllowed => false,
        Err(error) => return Err(error),
    };
    match project_task_field_edit(data_dir, &id, &task_id, &intent).await {
        Ok(mut request) => {
            request.field_intent = owner_read.then(|| Box::new(intent));
            Ok(TaskFieldEditPreparation::Submit(request))
        }
        // After the absent receipt read, a winner may already have moved
        // the revision or appended the criterion we tried to project.
        Err(error)
            if owner_read
                && matches!(error.code, ErrorCode::StaleRevision | ErrorCode::Invalid) =>
        {
            match read_task_field_receipt(data_dir, &id, &task_id, &intent).await {
                Ok(response) => Ok(TaskFieldEditPreparation::Replayed(response)),
                Err(readback) if readback.code == ErrorCode::NotFound => Err(error),
                Err(readback) => Err(readback),
            }
        }
        Err(error) => Err(error),
    }
}

async fn project_task_field_edit(
    data_dir: &Path,
    id: &str,
    task_id: &str,
    intent: &TaskFieldEditIntent,
) -> eliot_core::Result<TaskEditRequest> {
    let mut read = TaskGetRequest {
        task_id: task_id.to_owned(),
        section: "definition".to_owned(),
        rev: intent.expected_rev,
        content_digest: None,
        offset: None,
    };
    let mut text = String::new();
    let (rev, project_id) = loop {
        let page = client_call_checked(data_dir, &read, CheckedReplyShape::ObjectOrNull)
            .await
            .map_err(|error| match error {
                CheckedCallError::Call(error) | CheckedCallError::Reply(error) => error,
                _ => eliot_client::unreadable_daemon_result(TaskGetRequest::METHOD),
            })?;
        if text.len() + page.text.len() > MAX_TASK_DEFINITION_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Task definition exceeds the byte limit",
            ));
        }
        text.push_str(&page.text);
        let Some(next) = page.next_offset else {
            if sha256_hex(text.as_bytes()) != page.content_digest {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task definition digest does not match",
                ));
            }
            break (page.task.rev, page.task.project_id);
        };
        read.rev = Some(page.task.rev);
        read.content_digest = Some(page.content_digest);
        read.offset = Some(next);
    };
    // The definition view redacts credentials. Never resubmit that view as an edit.
    if text.contains(REDACTION_MARKER) || text.contains("[REDACTED:") {
        return Err(Error::new(
            ErrorCode::Invalid,
            "The definition view contains redacted text. Supply a complete definition and its revision to edit this Task.",
        ));
    }
    let mut definition: TaskDefinition = serde_json::from_str(&text)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Task definition is invalid"))?;
    if definition.project_id.is_empty() {
        definition.project_id = project_id;
    } else if definition.project_id != project_id {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task definition Project does not match",
        ));
    }
    intent.fields.clone().apply(&mut definition);
    let request = TaskEditRequest {
        id: id.to_owned(),
        task_id: task_id.to_owned(),
        expected_rev: rev,
        definition,
        field_intent: None,
    };
    request.validate()?;
    Ok(request)
}

/// A typed replay marker is emitted only after the Store proved equal
/// original intent. Read once with that intent; never submit another edit.
pub(crate) async fn read_field_edit_race(
    data_dir: &Path,
    request: &TaskEditRequest,
    error: Error,
) -> eliot_core::Result<TaskMutationResponse> {
    if error.code != ErrorCode::Conflict
        || error.failure_where.as_deref() != Some(TASK_FIELD_EDIT_REPLAY)
    {
        return Err(error);
    }
    let Some(intent) = request.field_intent.as_deref() else {
        return Err(error);
    };
    read_task_field_receipt(data_dir, &request.id, &request.task_id, intent)
        .await
        .map_err(|error| {
            if error.code == ErrorCode::NotFound {
                Error::new(
                    ErrorCode::Unknown,
                    "The exact Task field edit receipt could not be verified; do not repeat the edit.",
                )
            } else {
                error
            }
        })
}

async fn read_task_field_receipt(
    data_dir: &Path,
    id: &str,
    task_id: &str,
    intent: &TaskFieldEditIntent,
) -> eliot_core::Result<TaskMutationResponse> {
    let probe = TaskEditGetRequest {
        task_id: task_id.to_owned(),
        id: id.to_owned(),
        field_intent: Some(intent.fingerprint()?),
    };
    let response = client_call_checked(data_dir, &probe, CheckedReplyShape::ObjectOrNull)
        .await
        .map_err(|error| match error {
            CheckedCallError::Call(error) | CheckedCallError::Reply(error) => error,
            _ => eliot_client::unreadable_daemon_result(TaskEditGetRequest::METHOD),
        })?;
    intent.validate_retained_response(&response, None)?;
    Ok(response)
}

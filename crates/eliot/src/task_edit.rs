//! Shared preparation of a field edit before either frontend dispatches it.

use eliot_client::{CheckedCallError, CheckedReplyShape, client_call_checked};
use eliot_core::api::discovery::Checked;
use eliot_core::api::{
    MAX_TASK_DEFINITION_BYTES, REDACTION_MARKER, TaskDefinition, TaskEditGetRequest,
    TaskEditRequest, TaskGetRequest, TaskMutationResponse, inference::sha256_hex,
};
use eliot_core::{Error, ErrorCode};
use std::path::Path;

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct TaskFieldEdits {
    pub(crate) goal: Option<String>,
    pub(crate) add_criterion: Vec<String>,
    pub(crate) scope: Option<Vec<String>>,
    pub(crate) constraint: Option<Vec<String>>,
}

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
    if fields.goal.is_none()
        && fields.add_criterion.is_empty()
        && fields.scope.is_none()
        && fields.constraint.is_none()
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Specify at least one field to edit",
        ));
    }
    // Probe by mutation id before rebuilding: a retry must present the
    // original outcome instead of re-applying additive fields onto the
    // already-edited definition, which mis-validates as duplicate criteria.
    if let Some(response) = probe_task_edit_receipt(data_dir, &id, &task_id).await? {
        return Ok(TaskFieldEditPreparation::Replayed(response));
    }
    let mut read = TaskGetRequest {
        task_id: task_id.clone(),
        section: "definition".to_owned(),
        rev: expected_rev,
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
    if let Some(goal) = fields.goal {
        definition.goal = goal;
    }
    definition.criteria.extend(fields.add_criterion);
    if let Some(scope) = fields.scope {
        definition.scope = scope;
    }
    if let Some(constraints) = fields.constraint {
        definition.constraints = constraints;
    }
    let request = TaskEditRequest {
        id,
        task_id,
        expected_rev: rev,
        definition,
    };
    request.validate()?;
    Ok(TaskFieldEditPreparation::Submit(request))
}

/// Read back the retained receipt for a Task edit mutation id, if the
/// daemon admitted it for this task. A missing receipt means a fresh id.
/// A denied or ambiguous probe leaves the submit as the arbiter, as before:
/// the owner-only read is not authorized for agent callers.
async fn probe_task_edit_receipt(
    data_dir: &Path,
    id: &str,
    task_id: &str,
) -> eliot_core::Result<Option<TaskMutationResponse>> {
    let probe = TaskEditGetRequest {
        task_id: task_id.to_owned(),
        id: id.to_owned(),
    };
    match client_call_checked(data_dir, &probe, CheckedReplyShape::ObjectOrNull).await {
        Ok(response) => Ok(Some(response)),
        Err(CheckedCallError::Call(error) | CheckedCallError::Reply(error))
            if error.code == ErrorCode::NotFound =>
        {
            Ok(None)
        }
        Err(CheckedCallError::Call(error) | CheckedCallError::Reply(error))
            if matches!(
                error.code,
                ErrorCode::Unknown | ErrorCode::AdmissionUnknown | ErrorCode::NotAllowed
            ) =>
        {
            Ok(None)
        }
        Err(CheckedCallError::Call(error) | CheckedCallError::Reply(error)) => Err(error),
        Err(_) => Ok(None),
    }
}

//! Atomic Task admission for scheduled and manually selected folder briefs.

use super::*;
use eliot_core::api::{
    TaskCreateRequest, TaskMutationResponse, TriggerAction, TriggerFolderIntakeRequest,
    TriggerFolderSource, TriggersDefinition,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FolderTaskInput {
    pub assignment_key: String,
    pub brief: String,
    pub max_busy: u64,
    pub task: Option<TaskCreateRequest>,
    pub project_id: String,
    pub project_revision: i64,
    pub workflow_revision: i64,
}

impl Store {
    /// Read the retained result for the exact Owner intake request before the
    /// caller inspects the folder again. The payload digest binds trigger,
    /// revision and optional explicit brief name to the original id.
    pub fn folder_intake_receipt(
        &self,
        request: &TriggerFolderIntakeRequest,
    ) -> Result<Option<TaskMutationResponse>> {
        request.validate()?;
        self.ensure_committed_reads()?;
        let payload = serde_json::to_value(request).map_err(|_| {
            Error::new(ErrorCode::Internal, "folder intake request encoding failed")
        })?;
        let digest = canonical::digest(&payload)?;
        tasks::replay(
            &self.connection,
            &request.id,
            "folder",
            "triggers.folder_intake",
            &digest,
        )
    }

    /// Admit one scheduled folder brief through the stable trigger firing id.
    /// The trigger receipt, source dedupe row and Task commit share one Store
    /// transaction.
    pub fn admit_folder_trigger(
        &mut self,
        trigger: TriggerAdmission<'_>,
        input: FolderTaskInput,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        let firing = trigger.firing;
        let payload = (trigger.trigger_id, firing);
        self.folder_task_admission_tx(
            &firing.id,
            &payload,
            secrets,
            now,
            Some(trigger),
            |tx, _| {
                let (folder, template) =
                    accepted_folder_trigger_on(tx, trigger.trigger_id, firing.revision)?;
                validate_folder_input(&input, &folder, &template)?;
                admit_folder_task_tx(tx, &input, None, &firing.id, secrets, now)
            },
        )
    }

    /// Admit one manually selected folder brief. Replaying the request id
    /// returns the original Task receipt even if the trigger was later edited.
    pub fn admit_folder_intake(
        &mut self,
        request: &TriggerFolderIntakeRequest,
        input: FolderTaskInput,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        request.validate()?;
        if self.folder_intake_receipt(request)?.is_none() {
            self.ensure_task_control_durable()?;
        }
        let payload = request.clone();
        self.folder_task_admission_tx(&request.id, &payload, secrets, now, None, |tx, _| {
            let (folder, template) =
                accepted_folder_trigger_on(tx, &request.trigger_id, request.expected_rev)?;
            validate_folder_input(&input, &folder, &template)?;
            admit_folder_task_tx(
                tx,
                &input,
                request.include.as_deref(),
                &request.id,
                secrets,
                now,
            )
        })
    }
}

fn admit_folder_task_tx(
    tx: &Transaction<'_>,
    input: &FolderTaskInput,
    include: Option<&str>,
    operation_id: &str,
    secrets: &core::SecretPolicy,
    now: i64,
) -> Result<tasks::TaskAdmissionOutcome<TaskMutationResponse>> {
    let existing = assignment::folder_admission_on(tx, &input.assignment_key, &input.brief)?;
    if let Some(existing) = existing {
        let Some(task_id) = existing else {
            return Err(Error::new(
                ErrorCode::Conflict,
                "A legacy Agent already owns this folder brief",
            ));
        };
        let response = tasks::folder_task_create_receipt_on(tx, &task_id)?;
        return admission_outcome(response, "trigger.folder_source_replayed", Vec::new());
    }

    assignment::validate_folder_source_on(tx, &input.assignment_key, &input.brief, include)?;
    if let Some((blocking_tasks, count)) =
        assignment::folder_task_blockers_on(tx, &input.assignment_key, input.max_busy)?
    {
        return Err(Error::new(
            ErrorCode::Busy,
            format!(
                "folder assignment is at capacity ({count} open Tasks, {} shown)",
                blocking_tasks.len()
            ),
        ));
    }
    let request = input.task.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::StaleSubject,
            "the folder brief has no retained Task receipt",
        )
    })?;
    if request.id == operation_id || request.definition.project_id != input.project_id {
        return Err(Error::new(
            ErrorCode::BadState,
            "folder Task identity or project changed before admission",
        ));
    }
    let registration = projects::project_registration_tx(tx, &input.project_id)?;
    if registration.is_none_or(|project| project.revision != input.project_revision) {
        return Err(Error::new(
            ErrorCode::BadState,
            "folder Task project changed before admission",
        ));
    }
    let (workflow_revision, _) = tasks::accepted_task_workflow(tx)?;
    if workflow_revision != input.workflow_revision {
        return Err(Error::new(
            ErrorCode::BadState,
            "workflow changed before folder Task admission",
        ));
    }
    let created = tasks::create_folder_task_tx(tx, request, workflow_revision, secrets, now)?;
    assignment::record_folder_source_tx(
        tx,
        &input.assignment_key,
        &input.brief,
        &created.value.task_id,
        now,
    )?;
    admission_outcome(created.value, "trigger.folder_intake", created.events)
}

fn admission_outcome(
    response: TaskMutationResponse,
    event_kind: &'static str,
    events: Vec<Event>,
) -> Result<tasks::TaskAdmissionOutcome<TaskMutationResponse>> {
    let receipt = tasks::admission_response(&response)?;
    Ok(tasks::TaskAdmissionOutcome {
        task_id: response.task_id.clone(),
        receipt,
        response,
        event_kind,
        events,
        requeue: false,
    })
}

fn accepted_folder_trigger_on(
    tx: &Transaction<'_>,
    trigger_id: &str,
    revision: i64,
) -> Result<(TriggerFolderSource, Box<core::api::TaskDefinition>)> {
    let pending_revision: Option<Option<i64>> = tx
        .query_row(
            "SELECT pending_revision FROM trigger_checkpoints
             WHERE trigger_id=?1 AND revision=?2 AND enabled=1 AND retired=0
               AND disabled_reason IS NULL",
            params![trigger_id, revision],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(pending_revision) = pending_revision else {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "folder trigger is disabled or its revision changed",
        ));
    };
    if pending_revision.is_some_and(|pending| pending != revision) {
        return Err(Error::new(
            ErrorCode::Busy,
            "folder trigger is waiting for an earlier revision's firing",
        ));
    }
    let encoded: String = tx
        .query_row(
            "SELECT definition FROM accepted_definitions
             WHERE kind='triggers' AND revision=?1",
            [revision],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| Error::new(ErrorCode::StaleRevision, "folder trigger revision expired"))?;
    let definition: TriggersDefinition = serde_json::from_str(&encoded).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "accepted triggers are unreadable",
        )
    })?;
    let trigger = definition
        .triggers
        .into_iter()
        .find(|trigger| trigger.id == trigger_id && trigger.enabled)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::StaleRevision,
                "folder trigger is no longer enabled",
            )
        })?;
    if trigger.cron.is_none() || trigger.on_event.is_some() {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "folder intake requires an enabled cron trigger",
        ));
    }
    let folder = trigger
        .folder
        .ok_or_else(|| Error::new(ErrorCode::Unsupported, "trigger has no folder intake"))?;
    let TriggerAction::Task { definition } = trigger.action else {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "folder intake requires a Task action",
        ));
    };
    Ok((folder, definition))
}

fn validate_folder_input(
    input: &FolderTaskInput,
    folder: &TriggerFolderSource,
    template: &core::api::TaskDefinition,
) -> Result<()> {
    let task_definition_changed = input.task.as_ref().is_some_and(|task| {
        let mut expected = template.clone();
        expected.source_request = task.definition.source_request.clone();
        task.definition != expected
    });
    if input.assignment_key != folder.key
        || input.max_busy != folder.max_busy
        || input.project_id != template.project_id
        || task_definition_changed
    {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "folder intake source or Task template changed",
        ));
    }
    Ok(())
}

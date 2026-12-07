//! Folder-backed trigger source selection and owner manual intake.

use super::{Principal, Router, RpcParams, RpcReply, require_owner};
use crate::{automation::assignment, common::now_ms};
use eliot_core::api::{
    ProjectRegistrationView, TaskDefinition, TaskMutationResponse, TriggerAction,
    TriggerFolderIntakeRequest, TriggerFolderSource,
};
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::sync::LockExt;
use eliot_store::TriggerAdmission;
use std::{collections::HashSet, path::Path};

impl Router {
    pub(crate) async fn folder_task_workflow_revision(&self, checks: &[String]) -> Result<i64> {
        let store = self.inner.store.lock().await;
        let revision = store.current_workflow_policy()?.workflow_rev;
        let required = store.required_task_checks_for_workflow(revision)?;
        let required_names: HashSet<_> = required.iter().map(|(name, _)| name.as_str()).collect();
        let task_checks: HashSet<_> = checks.iter().map(String::as_str).collect();
        if task_checks != required_names {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "folder Task checks must match the supported required checks in the accepted workflow",
            ));
        }
        Ok(revision)
    }

    pub(crate) async fn admit_folder_trigger(
        &self,
        trigger: TriggerAdmission<'_>,
        folder: &TriggerFolderSource,
        template: TaskDefinition,
    ) -> Result<bool> {
        let input =
            match assignment::prepare_trigger_task_source(self, folder, &template, None).await {
                Ok(input) => input,
                Err(error)
                    if error.code == ErrorCode::BriefRequiresInclude
                        || error.failure_where.as_deref() == Some(assignment::EMPTY_FOLDER) =>
                {
                    return Ok(false);
                }
                Err(error) => return Err(error),
            };
        if let Some(task) = input.task.as_ref() {
            self.task_scope_admission(&task.definition).await?;
        }
        let policy = self.secret_policy_snapshot();
        let (mut store, _admission) = self.lock_after_task_controls(false).await?;
        if !self.background_admission_open() {
            return Err(Error::new(ErrorCode::Busy, "trigger admissions are paused"));
        }
        let change = store.admit_folder_trigger(trigger, input, &policy, now_ms())?;
        self.publish_locked(&change.events);
        Ok(!change.events.is_empty())
    }

    pub(super) async fn triggers_folder_intake(
        &self,
        params: RpcParams<'_, TriggerFolderIntakeRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        let secrets = self.secret_policy_snapshot();
        if let Some(receipt) = self
            .inner
            .store
            .lock()
            .await
            .folder_intake_receipt(&request)?
        {
            request.validate_response(&receipt)?;
            return RpcReply::encode(receipt).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "folder intake response could not be encoded",
                )
            });
        }
        let snapshot = {
            let store = self.inner.store.lock().await;
            if !self.background_admission_open() {
                return Err(Error::new(ErrorCode::Busy, "trigger admissions are paused"));
            }
            store.triggers_definition()?
        };
        if snapshot.triggers_rev != request.expected_rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "trigger definition changed before folder intake",
            ));
        }
        let trigger = snapshot
            .definition
            .as_ref()
            .and_then(|definition| {
                definition
                    .triggers
                    .iter()
                    .find(|trigger| trigger.id == request.trigger_id && trigger.enabled)
            })
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "enabled folder trigger not found"))?;
        if trigger.folder.is_none() || trigger.cron.is_none() || trigger.on_event.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "manual folder intake requires an enabled cron folder trigger",
            ));
        }
        let TriggerAction::Task { definition } = &trigger.action else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "folder trigger must create a Task",
            ));
        };
        let folder = trigger
            .folder
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "folder trigger source is missing"))?;
        let input = assignment::prepare_trigger_task_source(
            self,
            folder,
            definition,
            request.include.as_deref(),
        )
        .await?;
        if let Some(task) = input.task.as_ref() {
            self.task_scope_admission(&task.definition).await?;
        }
        let (mut store, _admission) = self.lock_after_task_controls(false).await?;
        if !self.background_admission_open() {
            return Err(Error::new(ErrorCode::Busy, "trigger admissions are paused"));
        }
        let change = store.admit_folder_intake(&request, input, &secrets, now_ms())?;
        self.publish_locked(&change.events);
        request.validate_response(&change.value)?;
        RpcReply::encode(change.value).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "folder intake response could not be encoded",
            )
        })
    }

    pub(crate) async fn folder_task_id(&self, key: &str, brief: &str) -> Result<Option<String>> {
        self.inner.store.lock().await.folder_task_id(key, brief)
    }

    pub(crate) async fn unadmitted_briefs(
        &self,
        key: &str,
        briefs: Vec<String>,
        include: Option<&str>,
    ) -> Result<(Vec<String>, bool)> {
        self.inner
            .store
            .lock()
            .await
            .unadmitted_briefs(key, briefs, include)
    }

    pub(crate) fn stable_assignment_briefs(
        &self,
        key: &str,
        folder: &Path,
        versions: &[(String, crate::automation::assignment::BriefVersion)],
    ) -> HashSet<String> {
        self.inner
            .assignment_observations
            .lock_recover()
            .stable_names(key, folder, versions)
    }

    pub(crate) async fn verify_folder_task_project(
        &self,
        id: &str,
    ) -> Result<ProjectRegistrationView> {
        let registration = self
            .inner
            .store
            .lock()
            .await
            .get_project_registration("owner", id)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unavailable,
                    "Folder Task project is not registered",
                )
            })?;
        crate::git_monitor::endpoint::validate_approved_endpoint(
            registration
                .git
                .as_ref()
                .and_then(|git| git.publication.as_ref())
                .and_then(|publication| publication.remotes.get("origin"))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotAllowed,
                        "Folder Task project needs an approved origin publication target",
                    )
                })?,
        )?;
        crate::project_registration::verify_project_registration(
            &self.inner.data_root,
            &registration,
        )
        .await?;
        Ok(registration)
    }
}

//! The `local.run` method: the window's buttons and the `swarm local`
//! commands, served by the local-model program through
//! [`crate::local_model`]. When the program finds nothing to run, the
//! problem becomes a Task of a project manager by the ordinary path
//! (`admit_task_create`), with the program's output in its request.

use super::{Principal, Router, require_owner};
use super::{RpcParams, RpcReply};
use eliot_core::api::{
    LocalAction, LocalRequest, LocalResponse, TaskCreateRequest, TaskDefinition, TaskKind, TaskMode,
};
use eliot_core::{Error, ErrorCode, Result};
use std::sync::atomic::{AtomicBool, Ordering};

/// One setup Task per daemon run is enough; the manager's Task stays
/// open until the setup works.
static SETUP_TASK_CREATED: AtomicBool = AtomicBool::new(false);

impl Router {
    pub(super) async fn local_run(
        &self,
        params: RpcParams<'_, LocalRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<LocalResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        let store = &self.inner.store;
        let answer = match request.action {
            LocalAction::Models => {
                let answer = crate::local_model::models(store).await;
                let empty = match &answer {
                    Ok(value) => value["models"]
                        .as_array()
                        .is_some_and(|models| models.is_empty()),
                    // Without the extension nobody asked for a local model.
                    Err(error) => error.code != ErrorCode::NotFound,
                };
                if empty {
                    let output = match &answer {
                        Ok(value) => value.to_string(),
                        Err(error) => error.to_string(),
                    };
                    self.create_local_setup_task(principal, &output).await;
                }
                answer
            }
            LocalAction::Load => {
                crate::local_model::up(store, request.model.as_deref().unwrap_or_default()).await
            }
            LocalAction::Unload => {
                crate::local_model::unload(store, request.model.as_deref().unwrap_or_default())
                    .await
            }
            LocalAction::Stop => crate::local_model::down(store).await,
        }?;
        RpcReply::encode(LocalResponse { result: answer }).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "local model answer could not be encoded",
            )
        })
    }

    /// The ordinary Task path: the first registered project takes the
    /// problem, its manager gets a Task whose request carries what the
    /// program said. Best effort — a failure here never hides the
    /// program's own answer from the person.
    async fn create_local_setup_task(&self, principal: &Principal, output: &str) {
        if SETUP_TASK_CREATED.swap(true, Ordering::SeqCst) {
            return;
        }
        let project = self.inner.store.read(|snapshot| {
            snapshot
                .list_project_registrations("owner", None, 1)
                .map(|mut rows| rows.pop().map(|row| row.id))
        });
        let Ok(Some(project_id)) = project else {
            return;
        };
        let definition = TaskDefinition {
            project_id,
            source_request: eliot_core::fence_untrusted_text(&format!(
                "The local model program found no model to run. Its `models` output:\n{output}"
            )),
            goal: "Find and set up the local model server so that `swarm local models` lists a model and `swarm local load` loads it.".to_owned(),
            criteria: vec![
                "R1: `swarm local models` lists at least one model and `swarm local load` loads it.".to_owned(),
            ],
            constraints: vec![
                "Do not rewrite the Owner's own server settings; the local-model program keeps its fitted copy beside its record.".to_owned(),
            ],
            scope: Vec::new(),
            kind: TaskKind::Report,
            mode: TaskMode::Aggregate,
            review: Some(true),
            class: None,
            checks: Vec::new(),
            depends: Vec::new(),
            required_sources: Vec::new(),
        };
        if definition.validate().is_err() {
            return;
        }
        let request = TaskCreateRequest {
            id: ulid::Ulid::generate().to_string(),
            definition,
        };
        let _ = self.admit_task_create(request, principal, None).await;
    }

    /// Daemon exit: stop the local server this daemon started, through
    /// the program (which stops only a server whose PID it recorded).
    pub(crate) async fn local_model_down_on_exit(&self) {
        crate::local_model::down_on_exit(&self.inner.store).await;
    }
}

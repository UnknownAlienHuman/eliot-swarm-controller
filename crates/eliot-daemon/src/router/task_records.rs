use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{
    BindingGetRequest, BindingGetResponse, BindingListRequest, BindingListResponse,
    TaskBudgetApproveRequest, TaskBudgetGetRequest, TaskBudgetView, TaskCancelRequest,
    TaskCreateRequest, TaskEditRequest, TaskGetRequest, TaskGetResponse,
    TaskListRequest, TaskListResponse, TaskManagerStartRequest, TaskManagerStartResponse,
    TaskMutationResponse, TaskPlanRequest, TaskPlanResponse,
};

impl Router {
    pub(super) async fn task_budget_get(
        &self,
        params: RpcParams<'_, TaskBudgetGetRequest>,
    ) -> Result<RpcReply<TaskBudgetView>> {
        let request = params.decode()?;
        request.validate()?;
        task_reply(
            self.inner
                .store
                .lock()
                .await
                .task_budget(&request.task_id)?,
        )
    }

    pub(super) async fn task_budget_approve(
        &self,
        params: RpcParams<'_, TaskBudgetApproveRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let request = params.decode()?;
        let policy = self.secret_policy_snapshot();
        let mut store = self.inner.store.lock().await;
        self.flush_task_controls(&mut store)?;
        let change =
            store.approve_task_budget(&principal_name(principal), &request, &policy, now_ms())?;
        self.flush_task_controls(&mut store)?;
        self.publish_locked(&change.events);
        task_reply(change.value)
    }

    pub(super) async fn task_create(
        &self,
        params: RpcParams<'_, TaskCreateRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let request = params.decode()?;
        let policy = self.secret_policy_snapshot();
        let mut store = self.inner.store.lock().await;
        self.flush_task_controls(&mut store)?;
        // Keep the Store guard through admission so a workflow edit cannot
        // move the head between the policy read and the Task commit.
        let workflow = store.current_workflow_policy();
        let change = store.create_task(
            &principal_name(principal),
            &request,
            workflow,
            &policy,
            now_ms(),
        )?;
        self.flush_task_controls(&mut store)?;
        self.publish_locked(&change.events);
        task_reply(change.value)
    }

    pub(super) async fn task_edit(
        &self,
        params: RpcParams<'_, TaskEditRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let request = params.decode()?;
        let policy = self.secret_policy_snapshot();
        let mut store = self.inner.store.lock().await;
        self.flush_task_controls(&mut store)?;
        let change = store.edit_task(&principal_name(principal), &request, &policy, now_ms())?;
        self.flush_task_controls(&mut store)?;
        self.publish_locked(&change.events);
        task_reply(change.value)
    }

    pub(super) async fn task_cancel(
        &self,
        params: RpcParams<'_, TaskCancelRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        let mut store = self.inner.store.lock().await;
        self.flush_task_controls(&mut store)?;
        let change = store.cancel_task(&principal_name(principal), &request, &policy, now_ms())?;
        self.flush_task_controls(&mut store)?;
        self.publish_locked(&change.events);
        task_reply(change.value)
    }

    pub(super) async fn task_list(
        &self,
        params: RpcParams<'_, TaskListRequest>,
    ) -> Result<RpcReply<TaskListResponse>> {
        let request = params.decode()?;
        let page = self.inner.store.lock().await.list_tasks(&request)?;
        task_reply(page)
    }

    pub(super) fn flush_task_controls(&self, store: &mut eliot_store::Store) -> Result<()> {
        crate::update_backup::drain_task_controls(&self.inner.data_root, store).map_err(|error| {
            let message = format!(
                "{}. Task dispatch is paused. The daemon will retry the pending record. If the journal remains unavailable, restore journal access or supply the matching files and restart.",
                error.message,
            );
            if let Err(notice) = store.record_task_control_notice(&message, now_ms()) {
                crate::logging::record(&self.secret_policy_snapshot(), "task.control_notice_failed", &[], Some(&notice));
            }
            Error::new(ErrorCode::AdmissionUnknown, message)
        })
    }

    pub(super) async fn task_get(
        &self,
        params: RpcParams<'_, TaskGetRequest>,
    ) -> Result<RpcReply<TaskGetResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let (task, definition, attempt, claim_blocker) = {
            let store = self.inner.store.lock().await;
            let (task, definition) = store.task_definition(&request.task_id)?;
            let (attempt, claim_blocker) = store.task_execution_projection(&request.task_id)?;
            (task, definition, attempt, claim_blocker)
        };
        let response = crate::work_truth::task_record_reads::read_task_definition_section(
            task,
            &definition,
            attempt,
            claim_blocker,
            &request,
            &self.secret_policy_snapshot(),
        )?;
        task_reply(response)
    }

    pub(super) async fn task_manager_start(
        &self,
        params: RpcParams<'_, TaskManagerStartRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskManagerStartResponse>> {
        let request = params.decode()?;
        let response = self
            .admit_task_manager(&principal_name(principal), &request)
            .await?;
        task_reply(response)
    }

    pub(super) async fn task_plan(
        &self,
        params: RpcParams<'_, TaskPlanRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskPlanResponse>> {
        let Principal::Attempt(scope, credential_digest) = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task plan submission requires an Attempt",
            ));
        };
        let request = params.decode()?;
        let policy = self.secret_policy_snapshot();
        let mut store = self.inner.store.lock().await;
        let change =
            store.submit_task_plan(scope, credential_digest, &request, &policy, now_ms())?;
        self.publish_locked(&change.events);
        task_reply(change.value)
    }

    pub(super) async fn binding_list(
        &self,
        params: RpcParams<'_, eliot_core::api::BindingListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::BindingListResponse>> {
        let request: BindingListRequest = params.decode()?;
        request.validate()?;
        let response = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_retained_work_read(
                &store,
                principal,
                &request.agent,
                request.generation,
            )?;
            let page = store.task_record_list(&request)?;
            BindingListResponse {
                agent: request.agent.clone(),
                generation: request.generation,
                revision: page.revision,
                tasks: page.tasks,
                next_cursor: page.next_cursor,
            }
        };
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "binding.list response encoding failed"))
    }

    pub(super) async fn binding_get(
        &self,
        params: RpcParams<'_, eliot_core::api::BindingGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::BindingGetResponse>> {
        let request: BindingGetRequest = params.decode()?;
        request.validate()?;
        let offset = request.offset.unwrap_or(0);
        let (task_ref, store_revision) = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_retained_work_read(
                &store,
                principal,
                &request.agent,
                request.generation,
            )?;
            let (task_ref, store_revision) = store
                .task_record_binding(&request.agent, request.generation, &request.task_command)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "task record not found"))?;
            (task_ref, store_revision)
        };
        let policy = SecretPolicy::new(self.daemon_secrets());
        let (text, next_offset, revision, content_digest) =
            crate::work_truth::task_record_reads::read_task_record_section(
                &self.inner.data_root,
                &task_ref,
                &request,
                &policy,
            )
            .await?;
        {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_retained_work_read(
                &store,
                principal,
                &request.agent,
                request.generation,
            )?;
            let current = store.task_record_binding(
                &request.agent,
                request.generation,
                &request.task_command,
            )?;
            if current
                .as_ref()
                .is_none_or(|(r, version)| r != &task_ref || *version != store_revision)
            {
                return Err(Error::new(
                    ErrorCode::StaleRevision,
                    "task record binding changed during read",
                ));
            }
        }
        let response = BindingGetResponse {
            agent: request.agent,
            generation: request.generation,
            task_command: request.task_command,
            section: request.section,
            revision,
            content_digest,
            offset,
            text,
            next_offset,
        };
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "binding.get response encoding failed"))
    }
}

fn task_reply<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    RpcReply::encode(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task response encoding failed"))
}

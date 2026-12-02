use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{CheckpointGetRequest, CheckpointListRequest};

impl Router {
    pub(super) async fn checkpoint_list(
        &self,
        params: RpcParams<'_, eliot_core::api::CheckpointListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::CheckpointListResponse>> {
        let request: CheckpointListRequest = params.decode()?;
        request.validate()?;
        let pending = self
            .checkpoint_read_binding(principal, &request.agent, request.generation)
            .await?;
        let root = crate::work_truth_repo::find(&self.inner.data_root).await?;
        let response = crate::work_truth::checkpoint_reads::list(
            root.as_deref(),
            &request,
            pending.as_deref(),
        )
        .await?;
        if pending
            != self
                .checkpoint_read_binding(principal, &request.agent, request.generation)
                .await?
        {
            return Err(Error::new(
                ErrorCode::StaleCursor,
                "checkpoint inventory changed during the read",
            ));
        }
        RpcReply::encode(response).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "checkpoint list response cannot be encoded",
            )
        })
    }

    pub(super) async fn checkpoint_get(
        &self,
        params: RpcParams<'_, eliot_core::api::CheckpointGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::CheckpointGetResponse>> {
        let request: CheckpointGetRequest = params.decode()?;
        request.validate()?;
        let pending = self
            .checkpoint_read_binding(principal, &request.agent, request.generation)
            .await?;
        if pending.as_deref() == Some(request.checkpoint_ref.as_str()) {
            return Err(Error::new(
                ErrorCode::RepositoryBusy,
                "checkpoint publication is still settling",
            ));
        }
        let root = crate::work_truth_repo::find(&self.inner.data_root)
            .await?
            .ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "checkpoint ref is no longer retained")
            })?;
        let response = crate::work_truth::checkpoint_reads::get(&root, &request).await?;
        let pending = self
            .checkpoint_read_binding(principal, &request.agent, request.generation)
            .await?;
        if pending.as_deref() == Some(request.checkpoint_ref.as_str()) {
            return Err(Error::new(
                ErrorCode::RepositoryBusy,
                "checkpoint publication is still settling",
            ));
        }
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "checkpoint response cannot be encoded"))
    }

    async fn checkpoint_read_binding(
        &self,
        principal: &Principal,
        agent: &str,
        generation: i64,
    ) -> Result<Option<String>> {
        let store = self.inner.store.lock().await;
        hierarchy::authorize_retained_work_read(&store, principal, agent, generation)?;
        store.uncommitted_checkpoint_ref(agent, generation)
    }
}

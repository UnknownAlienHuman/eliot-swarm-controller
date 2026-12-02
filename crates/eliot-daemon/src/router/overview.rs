//! Project overview routing and its principal boundary.
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::ProjectOverviewRequest;

impl Router {
    pub(super) async fn project_overview(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectOverviewRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectOverviewResponse>> {
        let request: ProjectOverviewRequest = params.decode()?;
        request.validate()?;
        if !matches!(principal, Principal::Owner | Principal::Agent { .. }) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project overview requires Owner or Agent authority",
            ));
        }
        let limits = crate::config::load_scope_limits(&self.inner.data_root)?;
        let principal = principal_name(principal);
        let response = {
            let store = self.inner.store.lock().await;
            store.project_overview(&limits, &request, &principal, now_ms())?
        };
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "project overview could not be encoded"))
    }
}

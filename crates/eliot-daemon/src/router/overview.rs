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
        let project_only = matches!(principal, Principal::RemoteAccess(..));
        // A remote manager reads a granted Project as the Owner would.
        let store_principal = match principal {
            Principal::Owner | Principal::RemoteAccess(..) => "owner".to_owned(),
            Principal::Agent { .. } => principal_name(principal),
            _ => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "project overview requires Owner, remote manager or Agent authority",
                ));
            }
        };
        let limits = crate::config::load_scope_limits(&self.inner.data_root)?;
        let response = {
            let store = self.inner.store.lock().await;
            self.reauthorize_remote_on(&store, principal, "project.overview", params.as_value())?;
            store.project_overview(&limits, &request, &store_principal, project_only, now_ms())?
        };
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "project overview could not be encoded"))
    }
}

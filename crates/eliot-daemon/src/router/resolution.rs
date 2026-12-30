//! Failed process custody resolution.
use super::{
    Principal, Router, RpcParams, RpcReply, contains_known_secret_including_keys, require_owner,
};
use eliot_core::{Error, Result};

impl Router {
    pub(super) async fn failed_custody_resolve(
        &self,
        params: RpcParams<'_, eliot_core::api::FailedCustodyResolveRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::FailedCustodyResolveResponse>> {
        require_owner(principal)?;
        if contains_known_secret_including_keys(params.as_value(), &self.inner.secrets) {
            return Err(Error::new(
                eliot_core::ErrorCode::SecretInPayload,
                "failed custody resolution contains a known credential",
            ));
        }
        let request = params.decode()?;
        request.validate()?;
        let change = self
            .inner
            .plugin_host
            .resolve_failed_custody(&request)
            .await?;
        self.publish_locked(&change.events);
        self.signal_progress();
        self.signal_launch_wake();
        RpcReply::encode_internal(change.value, "custody resolution could not be encoded")
    }
}

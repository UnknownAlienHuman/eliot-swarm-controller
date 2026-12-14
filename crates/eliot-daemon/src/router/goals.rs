//! Owner-only historical Agent Goal readback. Managed launches resolve to Tasks.

pub(super) mod launch;

use super::{
    Principal, Router, RpcParams, RpcReply, coordination::decode_coordination_request,
    require_owner,
};
use eliot_core::{
    Result,
    api::{GoalGetRequest, GoalView},
};

impl Router {
    pub(super) async fn goal_get(
        &self,
        params: RpcParams<'_, GoalGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<Option<GoalView>>> {
        let request = params.decode_with(|raw| {
            require_owner(principal)?;
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "goal.get",
                GoalGetRequest::validate,
            )
        })?;
        let view = self
            .inner
            .store
            .lock()
            .await
            .goal_get(&request.agent, request.mode.as_str())?;
        request.validate_response(&view)?;
        RpcReply::encode_internal(view, "goal state could not be encoded")
    }
}

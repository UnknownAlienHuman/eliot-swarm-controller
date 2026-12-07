//! Historical Agent Goal readback and mutation receipts. Fresh Agent Goal
//! mutations are retired; Task Goal classification remains in `launch`.

pub(super) mod launch;
mod project_worker;

pub(crate) use project_worker::run_project_checks;

use super::{
    Principal, Router, RpcParams, RpcReply, coordination::decode_coordination_request,
    require_owner,
};
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::{
    Error, Result,
    api::{
        GoalClearRequest, GoalGetRequest, GoalMode, GoalPauseRequest, GoalResumeRequest,
        GoalRetirementStatusRequest, GoalRoundCloseRequest, GoalRoundRequest, GoalRoundResponse,
        GoalSetRequest, GoalView,
    },
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

fn decode_goal_request<T>(
    params: &Value,
    principal: &Principal,
    secrets: &crate::router::plugin_host::SecretSet,
    method: &str,
    validate: fn(&T) -> Result<()>,
) -> Result<T>
where
    T: DeserializeOwned + schemars::JsonSchema,
{
    require_owner(principal)?;
    decode_coordination_request(params, secrets, method, validate)
}

fn require_eliot_mode(mode: GoalMode) -> Result<()> {
    if mode != GoalMode::Eliot {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "native Goal mode is not supported by the installed harness plugins",
        ));
    }
    Ok(())
}

fn retired_agent_goal_mutation() -> Error {
    Error::new(
        ErrorCode::Unsupported,
        "Agent Goal mutations have retired. Create or edit a Task instead.",
    )
}

impl Router {
    pub(super) async fn goal_set(
        &self,
        params: RpcParams<'_, GoalSetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<GoalView>> {
        let request = params.decode_with(|raw| {
            decode_goal_request(
                raw,
                principal,
                &self.inner.secrets,
                "goal.set",
                GoalSetRequest::validate,
            )
        })?;
        require_eliot_mode(request.mode)?;
        let principal = super::principal_name(principal);
        let view = self
            .inner
            .store
            .lock()
            .await
            .goal_set_replay(
                &request.agent,
                request.mode.as_str(),
                &request.id,
                &principal,
                &request.definition,
            )?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unsupported,
                    "Agent Goal creation and replacement have retired. Create a Task or edit the existing Task definition.",
                )
            })?;
        request.validate_response(&view)?;
        RpcReply::encode(view)
            .map_err(|_| Error::new(ErrorCode::Internal, "goal state could not be encoded"))
    }

    pub(super) async fn goal_get(
        &self,
        params: RpcParams<'_, GoalGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<Option<GoalView>>> {
        let request = params.decode_with(|raw| {
            decode_goal_request(
                raw,
                principal,
                &self.inner.secrets,
                "goal.get",
                GoalGetRequest::validate,
            )
        })?;
        require_eliot_mode(request.mode)?;
        // A missing Goal reads as none, never as an error.
        let view = self
            .inner
            .store
            .lock()
            .await
            .goal_get(&request.agent, request.mode.as_str())?;
        request.validate_response(&view)?;
        RpcReply::encode(view)
            .map_err(|_| Error::new(ErrorCode::Internal, "goal state could not be encoded"))
    }

    pub(super) async fn goal_retirement_status(
        &self,
        params: RpcParams<'_, GoalRetirementStatusRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::GoalRetirementStatus>> {
        let request = params.decode_with(|raw| {
            decode_goal_request(
                raw,
                principal,
                &self.inner.secrets,
                "goal.retirement_status",
                GoalRetirementStatusRequest::validate,
            )
        })?;
        request.validate()?;
        let status = self.inner.store.lock().await.goal_retirement_status()?;
        request.validate_response(&status)?;
        RpcReply::encode(status).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Goal retirement status could not be encoded",
            )
        })
    }

    pub(super) async fn goal_pause(
        &self,
        params: RpcParams<'_, GoalPauseRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<GoalView>> {
        let request = params.decode_with(|raw| {
            decode_goal_request(
                raw,
                principal,
                &self.inner.secrets,
                "goal.pause",
                GoalPauseRequest::validate,
            )
        })?;
        require_eliot_mode(request.mode)?;
        let principal = super::principal_name(principal);
        let payload = json!({
            "agent": &request.agent,
            "mode": request.mode.as_str(),
            "reason": request.reason.clone(),
        });
        let replay = self.inner.store.lock().await.goal_state_replay(
            &request.id,
            &principal,
            "goal.pause",
            &payload,
        )?;
        let view = replay.ok_or_else(retired_agent_goal_mutation)?;
        request.validate_response(&view)?;
        RpcReply::encode(view)
            .map_err(|_| Error::new(ErrorCode::Internal, "goal state could not be encoded"))
    }

    pub(super) async fn goal_clear(
        &self,
        params: RpcParams<'_, GoalClearRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<GoalView>> {
        let request = params.decode_with(|raw| {
            decode_goal_request(
                raw,
                principal,
                &self.inner.secrets,
                "goal.clear",
                GoalClearRequest::validate,
            )
        })?;
        require_eliot_mode(request.mode)?;
        let principal = super::principal_name(principal);
        let payload = json!({"agent": &request.agent, "mode": request.mode.as_str()});
        let replay = self.inner.store.lock().await.goal_state_replay(
            &request.id,
            &principal,
            "goal.clear",
            &payload,
        )?;
        let view = replay.ok_or_else(retired_agent_goal_mutation)?;
        request.validate_response(&view)?;
        RpcReply::encode(view)
            .map_err(|_| Error::new(ErrorCode::Internal, "goal state could not be encoded"))
    }

    pub(super) async fn goal_resume(
        &self,
        params: RpcParams<'_, GoalResumeRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<GoalView>> {
        let request = params.decode_with(|raw| {
            decode_goal_request(
                raw,
                principal,
                &self.inner.secrets,
                "goal.resume",
                GoalResumeRequest::validate,
            )
        })?;
        require_eliot_mode(request.mode)?;
        let principal = super::principal_name(principal);
        let payload = json!({"agent": &request.agent, "mode": request.mode.as_str()});
        let replay = self.inner.store.lock().await.goal_state_replay(
            &request.id,
            &principal,
            "goal.resume",
            &payload,
        )?;
        let view = replay.ok_or_else(retired_agent_goal_mutation)?;
        request.validate_response(&view)?;
        RpcReply::encode(view)
            .map_err(|_| Error::new(ErrorCode::Internal, "goal state could not be encoded"))
    }

    pub(super) async fn goal_round_close(
        &self,
        params: RpcParams<'_, GoalRoundCloseRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::GoalRoundCloseResponse>> {
        let request = params.decode_with(|raw| {
            decode_goal_request(
                raw,
                principal,
                &self.inner.secrets,
                "goal.round.close",
                GoalRoundCloseRequest::validate,
            )
        })?;
        let replay = self
            .inner
            .store
            .lock()
            .await
            .goal_round_close_replay(&request)?;
        let response = replay.ok_or_else(retired_agent_goal_mutation)?;
        request.validate_response(&response)?;
        RpcReply::encode(response).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Goal round close receipt could not be encoded",
            )
        })
    }

    pub(super) async fn goal_round(
        &self,
        params: RpcParams<'_, GoalRoundRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<GoalRoundResponse>> {
        let request = params.decode_with(|raw| {
            decode_goal_request(
                raw,
                principal,
                &self.inner.secrets,
                "goal.round",
                GoalRoundRequest::validate,
            )
        })?;
        require_eliot_mode(request.mode)?;
        let principal = super::principal_name(principal);
        let response = self
            .inner
            .store
            .lock()
            .await
            .goal_round_replay(&principal, &request, now_ms())?
            .ok_or_else(retired_agent_goal_mutation)?;
        request.validate_response(&response)?;
        RpcReply::encode(response).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "goal.round result could not be encoded",
            )
        })
    }
}

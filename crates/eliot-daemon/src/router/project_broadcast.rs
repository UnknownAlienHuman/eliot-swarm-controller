use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::ProjectBroadcastRequest;

impl Router {
    pub(super) async fn project_broadcast(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectBroadcastRequest>,
        principal: &Principal,
        owner_process: Option<&OwnerProcess>,
    ) -> Result<RpcReply<eliot_core::api::ProjectBroadcastResponse>> {
        let request: ProjectBroadcastRequest = params.decode()?;
        request.validate()?;
        if self
            .secret_policy_snapshot()
            .contains_value(params.as_value())
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "broadcast contains a known credential",
            ));
        }
        let change = {
            let mut store = self.inner.store.lock().await;
            let change = store.project_broadcast(
                &principal_name(principal),
                &request,
                owner_process,
                self.check_command_admission_mode("inject"),
                now_ms(),
            )?;
            self.publish_locked(&change.events);
            change
        };
        if !change.events.is_empty() {
            for recipient in &change.value.recipients {
                self.schedule_command(recipient.command_id.clone(), None);
            }
            self.signal_progress();
        }
        RpcReply::encode(change.value).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "project broadcast response could not be encoded",
            )
        })
    }
}

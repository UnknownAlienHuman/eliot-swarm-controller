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
            .contains_payload_secret(params.as_value())
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "broadcast contains a known credential",
            ));
        }
        let admission = self.check_command_admission_mode("inject");
        let name = principal_name(principal);
        let change = self
            .inner
            .store
            .write(|s, now| s.project_broadcast(&name, &request, owner_process, admission, now))?;
        self.publish_locked(&change.events);
        if !change.events.is_empty() {
            for recipient in &change.value.recipients {
                self.schedule_command(recipient.command_id.clone(), None);
            }
            self.signal_progress();
        }
        RpcReply::encode_internal(
            change.value,
            "project broadcast response could not be encoded",
        )
    }
}

//! Owner transfer admission; delivery stays on ordinary Router command workers.
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{CommandCancelRequest, HandoffRequest};

impl Router {
    pub(super) async fn swarm_handoff(
        &self,
        params: RpcParams<'_, eliot_core::api::HandoffRequest>,
        principal: &Principal,
        owner_process: Option<&OwnerProcess>,
    ) -> Result<RpcReply<eliot_core::api::HandoffResponse>> {
        let request: HandoffRequest = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        let principal = principal_name(principal);
        let source = self
            .inner
            .store
            .read(|store| store.handoff_source(&principal, &request))?;
        let git = self.prepare_handoff_facts(&source).await?;
        let change = {
            let mut store = self.inner.store.admission().await;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "drain prevents new handoffs",
                ));
            }
            if policy.contains_payload_secret(params.as_value()) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "handoff request contains a known credential",
                ));
            }
            let change = store.write(|s, now| {
                s.handoff(&principal, &request, &policy, owner_process, &git, now)
            })?;
            self.publish_locked(&change.events);
            // No await between commit and scheduling: cancellation cannot strand inputs.
            if change.is_new {
                for child in &change.value.children {
                    self.schedule_command(child.clone(), None);
                }
            }
            change
        };
        self.signal_progress();
        if change.is_new {
            self.notify_claim_conflicts(
                &change.value.to,
                &change.value.claims,
                &change.value.claim_conflicts,
                None,
            )
            .await;
        }
        RpcReply::encode(change.value)
            .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode handoff"))
    }

    pub(super) async fn command_cancel(
        &self,
        params: RpcParams<'_, eliot_core::api::CommandCancelRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::CommandCancelResponse>> {
        // Authority lives in the Store: Owner withdraws handoff inputs, or a
        // manager cancels a send it issued itself in its controlled scope
        // (handoff child, ordinary SEND or own selector SEND child).
        let request: CommandCancelRequest = params.decode()?;
        request.validate()?;
        let change = {
            let mut store = self.inner.store.admission().await;
            super::check_binding(store.read()?)?;
            let change = store.write(|s, now| {
                s.cancel_handoff_input(&principal_name(principal), &request, now)
            })?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        RpcReply::encode(change.value)
            .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode cancellation"))
    }
}

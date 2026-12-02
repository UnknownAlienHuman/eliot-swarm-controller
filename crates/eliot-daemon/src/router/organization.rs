//! Headless chat and work organization routing (step 4a).
//!
//! Placement is presentation, never authority: attach/detach/tag only
//! write the organizational overlay beside the Agent id through Owner-only
//! Store transactions.
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{
    ChatAttachRequest, ChatDetachRequest, ChatGroupRequest, ChatOrganizationMutationResponse,
    ChatOrganizationRequest, ChatOrganizationResponse, ChatTagRequest,
};

impl Router {
    pub(super) async fn chat_organization(
        &self,
        params: RpcParams<'_, ChatOrganizationRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ChatOrganizationResponse>> {
        require_owner(principal)?;
        let request: ChatOrganizationRequest = params.decode()?;
        request.validate()?;
        // Registered groups carry their project slot use beside the Owner
        // limit, read before the Store lock.
        let limits = crate::config::load_scope_limits(&self.inner.data_root)?;
        let principal = principal_name(principal);
        let response = {
            let store = self.inner.store.lock().await;
            store.chat_organization(&principal, &request, &limits, now_ms())?
        };
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "organization could not be encoded"))
    }

    async fn organization_mutation<T>(
        &self,
        principal: &Principal,
        request: T,
        apply: impl FnOnce(
            &mut eliot_store::Store,
            &str,
            &T,
            i64,
        ) -> Result<eliot_store::Change<ChatOrganizationMutationResponse>>,
    ) -> Result<RpcReply<ChatOrganizationMutationResponse>> {
        let change = {
            let mut store = self.inner.store.lock().await;
            let change = apply(&mut store, &principal_name(principal), &request, now_ms())?;
            self.publish_locked(&change.events);
            change
        };
        RpcReply::encode(change.value).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "organization mutation could not be encoded",
            )
        })
    }

    pub(super) async fn chat_attach(
        &self,
        params: RpcParams<'_, ChatAttachRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ChatOrganizationMutationResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        self.organization_mutation(principal, request, |store, name, request, now| {
            store.attach_chats(name, request, now)
        })
        .await
    }

    pub(super) async fn chat_detach(
        &self,
        params: RpcParams<'_, ChatDetachRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ChatOrganizationMutationResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        self.organization_mutation(principal, request, |store, name, request, now| {
            store.detach_chats(name, request, now)
        })
        .await
    }

    pub(super) async fn chat_tag(
        &self,
        params: RpcParams<'_, ChatTagRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ChatOrganizationMutationResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        self.organization_mutation(principal, request, |store, name, request, now| {
            store.tag_agents(name, request, now)
        })
        .await
    }

    pub(super) async fn chat_group(
        &self,
        params: RpcParams<'_, ChatGroupRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ChatOrganizationMutationResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        self.organization_mutation(principal, request, |store, name, request, now| {
            store.group_by_content(name, request, now)
        })
        .await
    }
}

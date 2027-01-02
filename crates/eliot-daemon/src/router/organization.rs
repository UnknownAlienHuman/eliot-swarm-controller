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

enum Mutation<'a> {
    Attach(&'a ChatAttachRequest),
    Detach(&'a ChatDetachRequest),
    Tag(&'a ChatTagRequest),
    Group(&'a ChatGroupRequest),
}

impl Router {
    pub(super) async fn chat_organization(
        &self,
        params: RpcParams<'_, ChatOrganizationRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ChatOrganizationResponse>> {
        require_owner(principal)?;
        let request: ChatOrganizationRequest = params.decode()?;
        request.validate()?;
        let principal = principal_name(principal);
        let response = self
            .read_snapshot(move |store| store.chat_organization(&principal, &request, now_ms()))
            .await?;
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "organization could not be encoded"))
    }

    async fn organization_mutation(
        &self,
        principal: &Principal,
        request: Mutation<'_>,
    ) -> Result<RpcReply<ChatOrganizationMutationResponse>> {
        let name = principal_name(principal);
        let change = {
            let mut store = self.inner.store.admission().await;
            let change = store.write(|s, now| match request {
                Mutation::Attach(request) => s.attach_chats(&name, request, now),
                Mutation::Detach(request) => s.detach_chats(&name, request, now),
                Mutation::Tag(request) => s.tag_agents(&name, request, now),
                Mutation::Group(request) => s.group_by_content(&name, request, now),
            })?;
            self.publish_locked(&change.events);
            change
        };
        RpcReply::encode_internal(change.value, "organization mutation could not be encoded")
    }

    pub(super) async fn chat_attach(
        &self,
        params: RpcParams<'_, ChatAttachRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ChatOrganizationMutationResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        self.organization_mutation(principal, Mutation::Attach(&request))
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
        self.organization_mutation(principal, Mutation::Detach(&request))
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
        self.organization_mutation(principal, Mutation::Tag(&request))
            .await
    }

    pub(super) async fn chat_group(
        &self,
        params: RpcParams<'_, ChatGroupRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ChatOrganizationMutationResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        self.organization_mutation(principal, Mutation::Group(&request))
            .await
    }
}

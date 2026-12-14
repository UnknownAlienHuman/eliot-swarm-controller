use super::{Principal, hierarchy, principal_name};
use crate::{rpc_latency::StoreHandle, turn_preview::TurnPreviews};
use eliot_core::{
    Result,
    api::{TurnPreviewWatchRequest, TurnPreviewWatchResponse},
};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

impl TurnPreviews {
    pub(super) async fn watch(
        &self,
        store: &StoreHandle,
        request: TurnPreviewWatchRequest,
        principal: &Principal,
    ) -> Result<TurnPreviewWatchResponse> {
        let principal_key = match principal {
            Principal::Agent { id, .. } => format!("agent:{id}"),
            Principal::RemoteAccess(_, call) => call.identity.principal(),
            other => principal_name(other),
        };
        let (mut watch, mut snapshot) = {
            if !store.read(|reader| authorized_active(reader, principal, &request))? {
                return Ok(ended());
            }
            // Close the check/subscribe race with a fresh committed read.
            let watch = self.subscribe(&request, principal_key)?;
            if !store.read(|reader| authorized_active(reader, principal, &request))? {
                return Ok(ended());
            }
            (watch, self.snapshot(&request))
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut waited = false;
        let mut response = loop {
            if *watch.updates.borrow() {
                break ended();
            }
            let current = Some(snapshot.as_ref().map_or(0, |snapshot| snapshot.revision));
            if request.revision != current {
                break TurnPreviewWatchResponse {
                    revision: current,
                    preview: snapshot.and_then(|snapshot| snapshot.render()),
                    ended: false,
                };
            }
            waited = true;
            if timeout_at(deadline, watch.updates.changed()).await.is_err() {
                break TurnPreviewWatchResponse {
                    revision: current,
                    preview: None,
                    ended: false,
                };
            }
            snapshot = self.snapshot(&request);
        };
        // The caller's generation or scope can change during a long poll.
        // Recheck once at disclosure, independently of wake frequency.
        if waited && !matches!(principal, Principal::Owner) {
            if !store.read(|reader| authorized_active(reader, principal, &request))? {
                response = ended();
            }
        } else if *watch.updates.borrow() {
            response = ended();
        }
        Ok(response)
    }
}

fn authorized_active(
    store: &eliot_store::Store,
    principal: &Principal,
    request: &TurnPreviewWatchRequest,
) -> Result<bool> {
    let agent = hierarchy::authorize_retained_work_read(
        store,
        principal,
        &request.agent,
        request.generation,
    )?;
    Ok(agent.generation == request.generation
        && agent.active_turn.as_deref() == Some(&request.turn_id))
}

fn ended() -> TurnPreviewWatchResponse {
    TurnPreviewWatchResponse {
        revision: None,
        preview: None,
        ended: true,
    }
}

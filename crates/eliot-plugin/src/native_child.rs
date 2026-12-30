use eliot_core::ErrorCode;
use eliot_core::{ChildRegistration, ChildRegistrationAck, Error, Result};
use tokio::time::Instant;

use crate::{PeerClient, protocol::ChildParams, session::EVENT_DEADLINE};

pub async fn register_child(
    host: &PeerClient,
    credential: &str,
    registration: ChildRegistration,
) -> Result<ChildRegistrationAck> {
    let params = serde_json::to_value(ChildParams {
        credential: credential.to_owned(),
        registration,
    })
    .map_err(|_| Error::new(ErrorCode::Internal, "child params could not be encoded"))?;
    let value = host
        .call("child", params, Instant::now() + EVENT_DEADLINE)
        .await?;
    crate::session::decode(&value, "Invalid native child registration")
}

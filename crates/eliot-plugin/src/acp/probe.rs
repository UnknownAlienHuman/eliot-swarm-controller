//! Read-only ACP metadata exchange.

use agent_client_protocol_schema::{
    ClientCapabilities, Implementation, InitializeRequest, InitializeResponse, ProtocolVersion,
};
use eliot_core as core;
use eliot_core::ErrorCode;
use serde_json::Value;
fn reader_initialize() -> InitializeRequest {
    InitializeRequest::new(ProtocolVersion::V1)
        .client_capabilities(ClientCapabilities::new())
        .client_info(Implementation::new(
            "eliot-reader",
            env!("CARGO_PKG_VERSION"),
        ))
}

/// One dedicated ACP reader. It does not attach to a conversation or send prompts.
pub struct Reader(super::native::AcpProcess);

pub async fn connect(
    launch: crate::native_transport::NativeLaunch,
    policy: core::SecretPolicy,
    until: tokio::time::Instant,
) -> core::Result<(Reader, bool)> {
    let mut process = super::native::AcpProcess::spawn(launch, policy).await?;
    let mut frames = process.take_frames()?;
    tokio::spawn(async move { while frames.recv().await.is_some() {} });
    let reader = Reader(process);
    let unavailable =
        || core::Error::new(ErrorCode::Unsupported, "ACP session inventory unavailable");
    let params = serde_json::to_value(reader_initialize()).map_err(|_| unavailable())?;
    let init = reader.call("initialize", params, until).await?;
    let init: InitializeResponse = serde_json::from_value(init).map_err(|_| unavailable())?;
    if init.protocol_version != ProtocolVersion::V1 {
        return Err(unavailable());
    }
    Ok((
        reader,
        init.agent_capabilities.session_capabilities.list.is_some(),
    ))
}
impl Reader {
    pub async fn call(
        &self,
        method: &str,
        params: Value,
        deadline: tokio::time::Instant,
    ) -> core::Result<Value> {
        self.0.client().call(method, params, deadline).await
    }
    pub async fn close(&mut self, deadline: tokio::time::Instant) -> core::Result<()> {
        self.0.close_gracefully(deadline).await?;
        self.0.drain_output(deadline).await
    }
}

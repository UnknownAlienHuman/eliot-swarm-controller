#![forbid(unsafe_code)]

pub mod capabilities;
pub(crate) mod catalog_presentation;
mod context_hooks;
mod events;
mod host;
pub mod install;
mod instructions;
mod local_provider;
mod native;
mod profile_config;
mod project_mcp;
mod quota;

pub async fn run_opencode() -> eliot_core::Result<()> {
    host::run().await
}

#[cfg(any(windows, target_os = "linux"))]
pub async fn run_attached_opencode(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    attachment: tokio::sync::watch::Receiver<Option<eliot_plugin::PeerClient>>,
) -> eliot_core::Result<()> {
    host::run_attached(Some(binding), requests, Some(attachment)).await
}

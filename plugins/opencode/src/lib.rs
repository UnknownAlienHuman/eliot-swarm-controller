#![forbid(unsafe_code)]

pub mod capabilities;
pub(crate) mod catalog_presentation;
mod host;
pub mod install;
mod instructions;
mod local_provider;
mod native;
mod profile_config;
mod project_mcp;
mod quota;
pub mod settings;

pub async fn run_opencode() -> eliot_core::Result<()> {
    eliot_plugin::acp::host::run(host::vendor()?).await
}

#[cfg(any(windows, target_os = "linux"))]
pub async fn run_attached_opencode(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    attachment: eliot_plugin::peer::RuntimeAttachment,
) -> eliot_core::Result<()> {
    eliot_plugin::acp::host::run_attached_runtime(host::vendor()?, binding, requests, attachment)
        .await
}

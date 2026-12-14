#![forbid(unsafe_code)]

mod acp_vendor;
pub mod capabilities;
pub(crate) mod catalog_presentation;
mod hook_config;
pub mod install;
mod instructions;
mod mcp;
mod native;
mod profile;
mod profile_config;

pub async fn run() -> eliot_core::Result<()> {
    eliot_plugin::acp::host::run(&acp_vendor::VENDOR).await
}

pub async fn run_attached_antigravity(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    daemon: eliot_plugin::peer::RuntimeAttachment,
) -> eliot_core::Result<()> {
    eliot_plugin::acp::host::run_attached_runtime(&acp_vendor::VENDOR, binding, requests, daemon)
        .await
}

pub async fn run_hook_helper() -> eliot_core::Result<()> {
    eliot_plugin::acp::hooks::run_helper().await
}

pub use profile_config::ANTIGRAVITY_MODES;

#![forbid(unsafe_code)]

pub mod capabilities;
pub(crate) mod catalog_presentation;
mod events;
mod hooks;
mod host;
pub mod install;
mod instructions;
mod mcp;
mod native;
mod profile;
mod profile_config;
mod session;
pub(crate) mod task;

pub async fn run() -> eliot_core::Result<()> {
    host::run().await
}

pub async fn run_attached_antigravity(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    daemon: tokio::sync::watch::Receiver<Option<eliot_plugin::PeerClient>>,
) -> eliot_core::Result<()> {
    host::run_attached_antigravity(binding, requests, daemon).await
}

pub async fn run_hook_helper() -> eliot_core::Result<()> {
    hooks::run_helper().await
}

pub use profile_config::ANTIGRAVITY_MODES;

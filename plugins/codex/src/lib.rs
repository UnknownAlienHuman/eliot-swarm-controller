#![forbid(unsafe_code)]

pub mod capabilities;
mod discovery;
mod events;
mod history;
mod host;
pub mod install;
mod instructions;
mod live_recovery;
mod mcp;
mod native;
mod native_child;
mod observe;
mod profile_config;
mod route;
mod task_hooks;

pub async fn run_codex() -> eliot_core::Result<()> {
    host::run().await
}

#[cfg(any(windows, target_os = "linux"))]
pub async fn run_attached_codex(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    attachment: tokio::sync::watch::Receiver<Option<eliot_plugin::PeerClient>>,
) -> eliot_core::Result<()> {
    host::run_attached(Some(binding), requests, attachment, None).await
}

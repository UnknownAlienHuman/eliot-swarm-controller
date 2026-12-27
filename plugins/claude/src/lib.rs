#![forbid(unsafe_code)]

pub mod capabilities;
mod events;
mod history;
mod host;
pub mod inference;
pub mod install;
mod instructions;
mod native;
mod owner_scan;
mod profile_config;

pub async fn run_claude() -> eliot_core::Result<()> {
    host::run().await
}

#[cfg(any(windows, target_os = "linux"))]
pub async fn run_attached_claude(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    attachment: eliot_plugin::peer::RuntimeAttachment,
) -> eliot_core::Result<()> {
    host::run_attached(requests, Some((binding, attachment))).await
}

pub use profile_config::{CLAUDE_EFFORT_LEVELS, CLAUDE_EFFORTS, CLAUDE_PERMISSION_MODES};

#![forbid(unsafe_code)]

pub(crate) mod allowance;
pub mod capabilities;
pub(crate) mod catalog_presentation;
mod events;
mod host;
pub mod install;
mod instructions;
mod native;
mod profile_config;
mod quota;

pub async fn run_muse() -> eliot_core::Result<()> {
    host::run().await
}

#[cfg(any(windows, target_os = "linux"))]
pub async fn run_attached_muse(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    attachment: tokio::sync::watch::Receiver<Option<eliot_plugin::PeerClient>>,
) -> eliot_core::Result<()> {
    host::run_attached(Some(binding), requests, Some(attachment)).await
}

pub use profile_config::{MUSE_APPROVALS, MUSE_PERMISSIONS};

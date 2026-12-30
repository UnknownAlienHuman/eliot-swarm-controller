//! Muse Code over ACP v1.
#![forbid(unsafe_code)]

pub mod capabilities;
pub mod install;
mod instructions;
mod profile_config;
mod quota;
mod vendor;

pub use profile_config::{MUSE_APPROVALS, MUSE_PERMISSIONS};

pub async fn run_muse() -> eliot_core::Result<()> {
    eliot_plugin::acp::host::run(&vendor::VENDOR).await
}

#[cfg(any(windows, target_os = "linux"))]
pub async fn run_attached_muse(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    attachment: eliot_plugin::peer::RuntimeAttachment,
) -> eliot_core::Result<()> {
    eliot_plugin::acp::host::run_attached_runtime(&vendor::VENDOR, binding, requests, attachment)
        .await
}

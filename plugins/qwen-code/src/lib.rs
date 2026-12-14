//! Qwen Code over the shared ACP v1 driver: `<runtime> <cli-entry.js> --acp`.

#![forbid(unsafe_code)]

pub mod capabilities;
pub mod install;
mod profile;
mod vendor;

/// Serve the Qwen Code plugin over stdio.
pub async fn run() -> eliot_core::Result<()> {
    eliot_plugin::acp::host::run(&vendor::VENDOR).await
}

/// Serve one Qwen Code Runtime attached to the daemon.
pub async fn run_attached_qwen_code(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    daemon: eliot_plugin::peer::RuntimeAttachment,
) -> eliot_core::Result<()> {
    eliot_plugin::acp::host::run_attached_runtime(&vendor::VENDOR, binding, requests, daemon).await
}

pub use profile::{QWEN_EFFORTS, QWEN_MODES};

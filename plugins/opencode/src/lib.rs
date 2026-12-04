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

/// OpenCode-owned data for the local Swarm installation's interactive login.
fn native_login_home(data_dir: &std::path::Path) -> std::path::PathBuf {
    data_dir.join("native-login")
}

fn native_login_database(data_dir: &std::path::Path) -> std::path::PathBuf {
    native_login_home(data_dir)
        .join("opencode")
        .join("opencode.db")
}

fn native_login_environment(
    data_dir: &std::path::Path,
) -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
    let database = native_login_database(data_dir);
    vec![
        (
            "XDG_DATA_HOME".into(),
            native_login_home(data_dir).into_os_string(),
        ),
        (
            "XDG_STATE_HOME".into(),
            database.with_extension("state").into_os_string(),
        ),
        ("OPENCODE_DB".into(), database.into_os_string()),
    ]
}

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

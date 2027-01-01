//! Composition and local helper entry points for the Swarm executable.

pub mod muse_agent;

use eliot_core::ErrorCode;
use eliot_core::api::{
    HarnessCapabilities,
    auth_login::{
        MAX_NATIVE_AUTH_HELPER_FRAME_BYTES, NATIVE_AUTH_HELPER_PROTOCOL_VERSION,
        NativeAuthHelperReply, NativeAuthHelperRequest, NativeAuthInvocationData,
        NativeAuthOperation,
    },
    desktop_recovery::{
        DESKTOP_RECOVERY_HELPER_PROTOCOL_VERSION, DesktopRecoveryHelperReply,
        DesktopRecoveryHelperRequest, DesktopRecoveryOperation,
        MAX_DESKTOP_RECOVERY_HELPER_FRAME_BYTES,
    },
    harness::NativeAuthState,
};
use eliot_core::{Error, Result};
use std::{
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};

/// Register the built-in adapters' capabilities before using profile policy.
pub fn register_harness_capabilities() -> eliot_core::Result<()> {
    eliot_plugin::harness_settings::register(&[
        eliot_plugin_codex::settings::DECLARATION,
        eliot_plugin_claude::settings::DECLARATION,
        eliot_plugin_opencode::settings::DECLARATION,
        eliot_plugin_muse::settings::DECLARATION,
        eliot_plugin_muse_agent::DECLARATION,
        eliot_plugin_antigravity::settings::DECLARATION,
        eliot_plugin_qwen_code::settings::DECLARATION,
    ]);
    type Builder = eliot_core::api::harness::HarnessCapabilitiesBuilder;
    let declarations: [(&str, Builder); 7] = [
        ("codex", eliot_plugin_codex::capabilities::declaration),
        ("claude", eliot_plugin_claude::capabilities::declaration),
        ("opencode", eliot_plugin_opencode::capabilities::declaration),
        ("muse", eliot_plugin_muse::capabilities::declaration),
        ("muse-agent", eliot_plugin_muse_agent::capabilities),
        (
            "antigravity",
            eliot_plugin_antigravity::capabilities::declaration,
        ),
        (
            "qwen-code",
            eliot_plugin_qwen_code::capabilities::declaration,
        ),
    ];
    eliot_core::api::register_harness_capabilities(declarations)
}

/// Record the owner's `config.toml` and rebuild the declarations from it.
pub fn configure_harness_capabilities(data_dir: &Path) -> Result<()> {
    let config_file = data_dir.join("config.toml");
    eliot_plugin::harness_settings::set_config_file(config_file.clone());
    HarnessCapabilities::set_config_file(config_file);
    HarnessCapabilities::refresh()
}

fn register_and_configure_harness_capabilities(data_dir: &Path) -> Result<()> {
    register_harness_capabilities()?;
    configure_harness_capabilities(data_dir)
}

/// Answer one local helper request, delimited by stdin EOF.
pub fn native_auth_helper_stdio() -> Result<()> {
    helper_stdio(
        "native auth helper",
        MAX_NATIVE_AUTH_HELPER_FRAME_BYTES,
        native_auth_reply,
        |error| NativeAuthHelperReply::Error { error },
    )
}

fn helper_stdio<Request: serde::de::DeserializeOwned, Reply: serde::Serialize>(
    name: &str,
    limit: usize,
    handle: impl FnOnce(Request) -> Result<Reply>,
    error_reply: impl Fn(Error) -> Reply,
) -> Result<()> {
    let reply = read_helper_request(name, limit)
        .and_then(handle)
        .unwrap_or_else(&error_reply);
    let encode = |reply| {
        serde_json::to_vec(reply).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                format!("could not encode {name} reply"),
            )
        })
    };
    let mut bytes = encode(&reply)?;
    if bytes.len() >= limit {
        bytes = encode(&error_reply(Error::new(
            ErrorCode::OutputTooLarge,
            format!("{name} reply exceeds its byte limit"),
        )))?;
    }
    bytes.push(b'\n');
    let mut stdout = io::stdout().lock();
    stdout
        .write_all(&bytes)
        .and_then(|()| stdout.flush())
        .map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                format!("could not write {name} reply"),
            )
        })
}

fn read_helper_request<Request: serde::de::DeserializeOwned>(
    name: &str,
    limit: usize,
) -> Result<Request> {
    let mut bytes = Vec::new();
    io::stdin()
        .lock()
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::new(ErrorCode::Invalid, format!("could not read {name} request")))?;
    if bytes.len() > limit {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("{name} request exceeds its byte limit"),
        ));
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| Error::new(ErrorCode::Invalid, format!("invalid {name} request")))
}

/// Run one offline desktop operation without starting or connecting to a daemon.
pub fn desktop_recovery_helper_stdio() -> Result<()> {
    helper_stdio(
        "desktop recovery helper",
        MAX_DESKTOP_RECOVERY_HELPER_FRAME_BYTES,
        desktop_recovery_reply,
        |error| DesktopRecoveryHelperReply::Error { error },
    )
}

fn desktop_recovery_reply(
    request: DesktopRecoveryHelperRequest,
) -> Result<DesktopRecoveryHelperReply> {
    let DesktopRecoveryHelperRequest {
        protocol_version,
        data_dir,
        operation,
    } = request;
    if protocol_version != DESKTOP_RECOVERY_HELPER_PROTOCOL_VERSION {
        return Err(Error::new(
            ErrorCode::UnsupportedProtocolVersion,
            format!(
                "desktop recovery helper requires protocol version {DESKTOP_RECOVERY_HELPER_PROTOCOL_VERSION}"
            ),
        ));
    }
    let data_dir = PathBuf::from(data_dir);
    if !data_dir.is_absolute() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "desktop recovery requires an absolute data directory",
        ));
    }
    if !eliot_client::client_is_owner(&data_dir)? {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "desktop recovery requires the local Owner",
        ));
    }
    Ok(match operation {
        DesktopRecoveryOperation::ReadSettings => {
            register_and_configure_harness_capabilities(&data_dir)?;
            DesktopRecoveryHelperReply::ReadSettings {
                protocol_version,
                response: eliot_daemon::read_settings_for_repair(&data_dir)?,
            }
        }
        DesktopRecoveryOperation::SaveSettings(request) => {
            register_and_configure_harness_capabilities(&data_dir)?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "could not start the desktop recovery runtime",
                    )
                })?;
            DesktopRecoveryHelperReply::SaveSettings {
                protocol_version,
                response: runtime
                    .block_on(eliot_daemon::save_settings_for_repair(&data_dir, &request))?,
            }
        }
        DesktopRecoveryOperation::CreatePrivateDataDirectory => {
            let data_dir = eliot_daemon::bootstrap::ensure_private_data_dir(&data_dir)?;
            DesktopRecoveryHelperReply::CreatePrivateDataDirectory {
                protocol_version,
                data_dir: data_dir.into_os_string(),
            }
        }
        DesktopRecoveryOperation::PersistSelectedDataDirectory => {
            eliot_daemon::persist_selected_root(&data_dir)?;
            DesktopRecoveryHelperReply::PersistSelectedDataDirectory { protocol_version }
        }
    })
}

fn native_auth_reply(request: NativeAuthHelperRequest) -> Result<NativeAuthHelperReply> {
    let NativeAuthHelperRequest {
        protocol_version,
        harness,
        operation,
        data_dir,
    } = request;
    if protocol_version != NATIVE_AUTH_HELPER_PROTOCOL_VERSION {
        return Err(Error::new(
            ErrorCode::UnsupportedProtocolVersion,
            format!(
                "native auth helper requires protocol version {NATIVE_AUTH_HELPER_PROTOCOL_VERSION}"
            ),
        ));
    }
    if !data_dir.is_absolute() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "native auth helper data directory must be absolute",
        ));
    }
    register_and_configure_harness_capabilities(&data_dir)?;
    let capabilities = HarnessCapabilities::for_harness(&harness).ok_or_else(|| {
        Error::new(
            ErrorCode::Unsupported,
            "native auth helper does not recognize the harness",
        )
    })?;
    let capabilities = capabilities.native_auth;
    match operation {
        NativeAuthOperation::ResolveLogin => {
            let invocation = capabilities
                .and_then(|capabilities| capabilities.login)
                .and_then(|command| (command.resolve)())
                .filter(|(executable, _)| executable.is_absolute())
                .map(|(executable, args)| NativeAuthInvocationData {
                    executable,
                    args,
                    environment: Vec::new(),
                });
            Ok(NativeAuthHelperReply::ResolveLogin {
                protocol_version,
                invocation,
            })
        }
        NativeAuthOperation::Probe => {
            let state = capabilities
                .and_then(|capabilities| capabilities.signed_in_check)
                .and_then(|check| {
                    let (executable, args) = (check.command.resolve)()?;
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .ok()?;
                    let output = runtime
                        .block_on(eliot_client::process::bounded_output_with_env(
                            &executable,
                            &args,
                            None,
                            &[],
                            64 * 1024,
                            Duration::from_secs(20),
                        ))
                        .ok()?;
                    Some((check.classify)(
                        output.status.code(),
                        &output.stdout,
                        &output.stderr,
                    ))
                })
                .unwrap_or(NativeAuthState::Unknown);
            Ok(NativeAuthHelperReply::Probe {
                protocol_version,
                state,
            })
        }
    }
}

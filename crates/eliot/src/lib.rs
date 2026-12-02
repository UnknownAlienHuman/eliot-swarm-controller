//! Composition shared by the controller and the desktop settings editor.

use eliot_core::api::{
    HarnessCapabilities,
    auth_login::{
        MAX_NATIVE_AUTH_HELPER_FRAME_BYTES, NATIVE_AUTH_HELPER_PROTOCOL_VERSION,
        NativeAuthHelperReply, NativeAuthHelperRequest, NativeAuthInvocationData,
        NativeAuthOperation,
    },
    harness::NativeAuthState,
};
use eliot_core::{Error, Result};
use std::{
    io::{self, Read, Write},
    time::Duration,
};

/// Register the built-in adapters' capabilities before using profile policy.
pub fn register_harness_capabilities() -> eliot_core::Result<()> {
    eliot_core::api::register_harness_capabilities([
        ("codex", eliot_plugin_codex::capabilities::declaration()),
        ("claude", eliot_plugin_claude::capabilities::declaration()),
        (
            "opencode",
            eliot_plugin_opencode::capabilities::declaration(),
        ),
        ("muse", eliot_plugin_muse::capabilities::declaration()),
        (
            "antigravity",
            eliot_plugin_antigravity::capabilities::declaration(),
        ),
    ])
}

/// Answer one local helper request, delimited by stdin EOF.
pub fn native_auth_helper_stdio() -> Result<()> {
    let reply = read_native_auth_request().and_then(native_auth_reply);
    let mut bytes =
        serde_json::to_vec(&reply.unwrap_or_else(|error| NativeAuthHelperReply::Error { error }))
            .map_err(|_| Error::new("internal", "could not encode native auth helper reply"))?;
    if bytes.len() >= MAX_NATIVE_AUTH_HELPER_FRAME_BYTES {
        bytes = serde_json::to_vec(&NativeAuthHelperReply::Error {
            error: Error::new(
                "output_too_large",
                "native auth helper reply exceeds its byte limit",
            ),
        })
        .map_err(|_| Error::new("internal", "could not encode native auth helper error"))?;
    }
    bytes.push(b'\n');
    let mut stdout = io::stdout().lock();
    stdout
        .write_all(&bytes)
        .and_then(|()| stdout.flush())
        .map_err(|_| Error::new("unavailable", "could not write native auth helper reply"))
}

fn read_native_auth_request() -> Result<NativeAuthHelperRequest> {
    let mut bytes = Vec::new();
    io::stdin()
        .lock()
        .take(MAX_NATIVE_AUTH_HELPER_FRAME_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::new("invalid", "could not read native auth helper request"))?;
    if bytes.len() > MAX_NATIVE_AUTH_HELPER_FRAME_BYTES {
        return Err(Error::new(
            "invalid",
            "native auth helper request exceeds its byte limit",
        ));
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| Error::new("invalid", "invalid native auth helper request"))
}

fn native_auth_reply(request: NativeAuthHelperRequest) -> Result<NativeAuthHelperReply> {
    let NativeAuthHelperRequest {
        protocol_version,
        harness,
        operation,
    } = request;
    if protocol_version != NATIVE_AUTH_HELPER_PROTOCOL_VERSION {
        return Err(Error::new(
            "unsupported_protocol_version",
            format!(
                "native auth helper requires protocol version {NATIVE_AUTH_HELPER_PROTOCOL_VERSION}"
            ),
        ));
    }
    register_harness_capabilities()?;
    let capabilities = HarnessCapabilities::for_harness(&harness)
        .ok_or_else(|| {
            Error::new(
                "unsupported",
                "native auth helper does not recognize the harness",
            )
        })?
        .native_auth;
    match operation {
        NativeAuthOperation::ResolveLogin => {
            let invocation = capabilities
                .and_then(|capabilities| capabilities.login)
                .and_then(|command| (command.resolve)())
                .filter(|(executable, _)| executable.is_absolute())
                .map(|(executable, args)| NativeAuthInvocationData { executable, args });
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
                        .block_on(eliot_client::process::bounded_output(
                            &executable,
                            &args,
                            None,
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

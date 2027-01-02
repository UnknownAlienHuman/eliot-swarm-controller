//! Command-hook helper and private IPC for ACP vendors whose CLI runs Eliot on
//! `PreInvocation` and `Stop` (Google Antigravity).

use eliot_core::ErrorCode;
use std::{ffi::OsString, sync::Arc, time::Duration};

use crate::{
    MAX_FRAME_BYTES,
    native_transport::{ProcessBirthIdentity, current_process_birth_identity},
};
use eliot_core::{Error, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    time::timeout,
};
use ulid::Ulid;

/// Environment variable specifying the private IPC endpoint address.
pub const ENV_HOOK_ENDPOINT: &str = "ELIOT_AGY_HOOK_ENDPOINT";

/// Environment variable carrying the scoped authentication token for private hook IPC.
pub const ENV_HOOK_TOKEN: &str = "ELIOT_AGY_HOOK_TOKEN";

/// Environment variable specifying the path to the Eliot hook helper executable.
pub const ENV_HOOK_HELPER: &str = "ELIOT_AGY_HOOK_HELPER";

/// The current Eliot executable, which serves as the hook helper.
pub fn hook_helper_path() -> Result<std::path::PathBuf> {
    let helper = std::env::current_exe()
        .map_err(|_| Error::new(ErrorCode::IoError, "Could not locate the Eliot hook helper"))?;
    if !helper.is_absolute() || !helper.is_file() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Eliot hook helper path is not an existing absolute executable",
        ));
    }
    Ok(helper)
}

/// Named group installed in the private per-generation `.agents/hooks.json`.
pub const DEFAULT_HOOK_NAME: &str = "eliot-system-context";

/// Build the named-group hook configuration owned by an Antigravity instance.
pub fn hooks_json(group_name: &str, command: &str) -> serde_json::Value {
    let handler = serde_json::json!([{"type": "command", "command": command}]);
    serde_json::json!({
        (group_name): {
            "PreInvocation": handler.clone(),
            "Stop": handler,
        }
    })
}

/// Serialized `IpcQueryResponse` wrapper and newline around one `HookOutput`.
pub const IPC_WRAPPER_OVERHEAD_BYTES: usize = br#"{"accepted":true,"output":}"#.len() + 1;

/// Maximum framed line for the combined context and steer response.
pub const MAX_HOOK_FRAME_BYTES: usize = 2 * MAX_FRAME_BYTES + IPC_WRAPPER_OVERHEAD_BYTES;

/// Timeout for helper IPC query operations.
const IPC_TIMEOUT: Duration = Duration::from_secs(5);

/// Hook invocation payload received on stdin from the vendor runner.
///
/// Matches the hook wire fields observed on AGY 1.5.14. `PreInvocation`
/// carries invocation counters; `Stop` carries terminationReason and error.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HookInput {
    pub conversation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_num: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_num_steps: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub termination_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcript_path: Option<String>,
}

impl HookInput {
    pub fn is_stop(&self) -> bool {
        self.termination_reason.is_some()
    }

    pub fn starts_execution(&self) -> bool {
        !self.is_stop() && self.invocation_num == Some(0)
    }
}

/// Helper origin identity alias carried through IPC queries.
pub type HelperOrigin = ProcessBirthIdentity;

/// Vendor hook response output to stdout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct HookOutput {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inject_steps: Vec<HookStep>,
}

impl HookOutput {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn with_system_message(message: impl Into<String>) -> Self {
        Self {
            inject_steps: vec![HookStep::system_message(message)],
        }
    }
}

/// Individual step injected before model invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookStep {
    pub system_message: HookSystemMessage,
}

/// The nested message payload supported by the current PreInvocation schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookSystemMessage {
    pub system_message: String,
}

impl HookStep {
    pub fn system_message(message: impl Into<String>) -> Self {
        Self {
            system_message: HookSystemMessage {
                system_message: message.into(),
            },
        }
    }
}

/// Helper query sent by the command hook helper to the owning plugin session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IpcQuery {
    pub token: String,
    pub input: HookInput,
    pub origin: HelperOrigin,
}

/// Response returned by the owning plugin session to the helper carrying full HookOutput.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IpcQueryResponse {
    pub accepted: bool,
    pub output: HookOutput,
}

/// Report returned by the helper to the plugin recording stdout write outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IpcWriteReport {
    pub token: String,
    pub success: bool,
    pub error: Option<String>,
}

/// Acknowledgment of the write report sent by the plugin to the helper.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IpcWriteAck {
    pub acknowledged: bool,
}

/// Session-owned private listener for Antigravity lifecycle hooks.
pub struct HookServer {
    endpoint: String,
    token: Arc<String>,
    listener: TcpListener,
}

impl HookServer {
    /// Bind a new private loopback IPC listener on an ephemeral port.
    pub async fn bind() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await.map_err(|e| {
            Error::new(
                ErrorCode::IpcBind,
                format!("Failed to bind hook IPC listener: {e}"),
            )
        })?;
        let local_addr = listener.local_addr().map_err(|e| {
            Error::new(
                ErrorCode::IpcBind,
                format!("Failed to read local socket address: {e}"),
            )
        })?;
        let endpoint = local_addr.to_string();
        let token = Arc::new(Ulid::generate().to_string());

        Ok(Self {
            endpoint,
            token,
            listener,
        })
    }

    /// Read the scoped random token string.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// Produce scoped environment pairs to pass to the native child process.
    pub fn endpoint_env(&self) -> Vec<(OsString, OsString)> {
        vec![
            (ENV_HOOK_ENDPOINT.into(), self.endpoint.clone().into()),
            (ENV_HOOK_TOKEN.into(), (*self.token).clone().into()),
        ]
    }

    /// Accept the next authenticated hook invocation connection from the helper.
    pub async fn accept(&self) -> Result<HookCallback> {
        loop {
            let (stream, _) = self.listener.accept().await.map_err(|e| {
                Error::new(
                    ErrorCode::IpcAccept,
                    format!("Failed to accept hook connection: {e}"),
                )
            })?;

            let (read_half, mut write_half) = stream.into_split();
            let mut reader = BufReader::new(read_half);

            let Ok(query) = read_json_line::<_, IpcQuery>(&mut reader).await else {
                continue;
            };

            if query.token != *self.token {
                let resp = IpcQueryResponse {
                    accepted: false,
                    output: HookOutput::empty(),
                };
                let _ = write_json_line(&mut write_half, &resp).await;
                continue;
            }

            return Ok(HookCallback {
                input: query.input,
                origin: query.origin,
                parts: (reader, write_half),
                token: Arc::clone(&self.token),
            });
        }
    }
}

/// Active hook callback handle held by the owning plugin session.
pub struct HookCallback {
    pub input: HookInput,
    pub origin: HelperOrigin,
    parts: (BufReader<OwnedReadHalf>, OwnedWriteHalf),
    token: Arc<String>,
}

impl HookCallback {
    /// Read the incoming hook input DTO.
    pub fn input(&self) -> &HookInput {
        &self.input
    }

    /// Read the immutable origin metadata captured at helper process creation.
    pub fn origin(&self) -> &HelperOrigin {
        &self.origin
    }

    /// Send the hook response and require the helper's confirmed stdout write.
    pub async fn respond(self, output: HookOutput) -> Result<()> {
        let (mut reader, mut write_half) = self.parts;
        let resp = IpcQueryResponse {
            accepted: true,
            output,
        };
        write_json_line(&mut write_half, &resp).await?;
        let report: IpcWriteReport = read_json_line(&mut reader).await?;

        if report.token != *self.token {
            return Err(Error::new(
                ErrorCode::AuthRejected,
                "Unauthorized report token",
            ));
        }

        if !report.success {
            return Err(Error::new(
                ErrorCode::WriteFailed,
                report
                    .error
                    .unwrap_or_else(|| "Helper reported stdout write failure".to_string()),
            ));
        }
        Ok(())
    }
}

/// Hidden CLI helper entrypoint invoked by `swarm plugin antigravity-hook`.
pub async fn run_helper() -> Result<()> {
    // If managed endpoint/token are absent, emit an empty JSON object and exit successfully.
    // This check runs before process birth query so outside-session invocations don't query OS identity.
    let (Ok(endpoint), Ok(token)) = (
        std::env::var(ENV_HOOK_ENDPOINT),
        std::env::var(ENV_HOOK_TOKEN),
    ) else {
        write_stdout_json(&HookOutput::empty()).await?;
        return Ok(());
    };

    let origin = current_process_birth_identity().map_err(|e| {
        Error::new(
            e.code.clone(),
            format!("Could not read helper process birth identity: {e}"),
        )
    })?;

    let mut stdin = tokio::io::stdin();
    let Ok(Ok(input)) = timeout(IPC_TIMEOUT, read_hook_input(&mut stdin)).await else {
        best_effort_empty().await;
        return Ok(());
    };

    let Ok(Ok(stream)) = timeout(IPC_TIMEOUT, TcpStream::connect(&endpoint)).await else {
        best_effort_empty().await;
        return Ok(());
    };

    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let query = IpcQuery {
        token: token.clone(),
        input,
        origin,
    };

    if write_json_line(&mut write_half, &query).await.is_err() {
        best_effort_empty().await;
        return Ok(());
    }

    let Ok(query_resp) = read_json_line::<_, IpcQueryResponse>(&mut reader).await else {
        best_effort_empty().await;
        return Ok(());
    };

    let output = if query_resp.accepted {
        query_resp.output
    } else {
        HookOutput::empty()
    };

    let write_res = write_stdout_json(&output).await;
    let (success, error) = match &write_res {
        Ok(()) => (true, None),
        Err(e) => (false, Some(e.to_string())),
    };

    let report = IpcWriteReport {
        token,
        success,
        error,
    };
    let _ = write_json_line(&mut write_half, &report).await;

    write_res
}

async fn write_json_line<W: AsyncWriteExt + Unpin, T: Serialize>(
    writer: &mut W,
    value: &T,
) -> Result<()> {
    let mut bytes =
        serde_json::to_vec(value).map_err(|e| Error::new(ErrorCode::JsonEncode, e.to_string()))?;
    bytes.push(b'\n');
    timeout(IPC_TIMEOUT, async {
        writer.write_all(&bytes).await?;
        writer.flush().await
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Timeout, "Timed out writing hook IPC message"))?
    .map_err(|e| {
        Error::new(
            ErrorCode::IpcWrite,
            format!("Failed to write hook IPC message: {e}"),
        )
    })
}

async fn read_json_line<R: AsyncBufReadExt + Unpin, T: DeserializeOwned>(
    reader: &mut R,
) -> Result<T> {
    let line = timeout(IPC_TIMEOUT, async {
        let mut line = String::new();
        let mut take = reader.take(MAX_HOOK_FRAME_BYTES as u64);
        let bytes_read = take.read_line(&mut line).await.map_err(|e| {
            Error::new(
                ErrorCode::IpcRead,
                format!("Failed to read framed line: {e}"),
            )
        })?;
        if bytes_read == 0 {
            return Err(Error::new(
                ErrorCode::IpcEof,
                "IPC stream closed unexpectedly",
            ));
        }
        if !line.ends_with('\n') {
            return Err(Error::new(
                ErrorCode::IpcFrameOversized,
                "Framed line exceeded maximum byte limit or was not terminated with a newline",
            ));
        }
        Ok(line)
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Timeout, "Timed out reading hook IPC message"))??;
    serde_json::from_str(&line).map_err(|e| {
        Error::new(
            ErrorCode::IpcDecode,
            format!("Invalid hook IPC message: {e}"),
        )
    })
}

async fn best_effort_empty() {
    let _ = write_stdout_json(&HookOutput::empty()).await;
}

async fn read_hook_input<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<HookInput> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    while buffer.len() < MAX_HOOK_FRAME_BYTES {
        let max_to_read = (MAX_HOOK_FRAME_BYTES - buffer.len()).min(chunk.len());
        let n = reader.read(&mut chunk[..max_to_read]).await.map_err(|e| {
            Error::new(
                ErrorCode::StdinRead,
                format!("Failed to read hook input from stdin: {e}"),
            )
        })?;
        if n == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..n]);
        if let Ok(input) = serde_json::from_slice::<HookInput>(&buffer) {
            return Ok(input);
        }
    }
    serde_json::from_slice::<HookInput>(&buffer).map_err(|e| {
        Error::new(
            ErrorCode::StdinParse,
            format!("Failed to parse HookInput JSON: {e}"),
        )
    })
}

async fn write_stdout_json(output: &HookOutput) -> Result<()> {
    let json_bytes = serde_json::to_vec(output).map_err(|e| {
        Error::new(
            ErrorCode::JsonEncode,
            format!("Failed to encode HookOutput: {e}"),
        )
    })?;
    let mut stdout = tokio::io::stdout();
    timeout(IPC_TIMEOUT, async {
        stdout.write_all(&json_bytes).await?;
        stdout.write_all(b"\n").await?;
        stdout.flush().await?;
        Ok::<(), std::io::Error>(())
    })
    .await
    .map_err(|_| {
        Error::new(
            ErrorCode::Timeout,
            "Timed out writing hook output to stdout",
        )
    })?
    .map_err(|e| {
        Error::new(
            ErrorCode::StdoutWrite,
            format!("Failed to write to stdout: {e}"),
        )
    })?;
    Ok(())
}

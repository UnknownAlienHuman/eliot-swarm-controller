//! Read-only ACP metadata exchange.

use std::{ffi::OsString, path::Path, process::Stdio, time::Duration};

use eliot_core as core;
use eliot_core::ErrorCode;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Output bound for each probe stream.
const ACP_PROBE_OUTPUT_LIMIT: usize = 64 * 1024;

async fn kill_and_reap_probe(child: &mut tokio::process::Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}

/// One bounded read-only ACP exchange with a fresh native process: send
/// `initialize` (ACP v1), then each request in order, and return each
/// request's `result`. No session is created by this helper; the caller
/// chooses read-only methods. Notifications and agent-to-client requests are
/// ignored. There is no wall-clock limit: the exchange ends with the last
/// reply, or fails when the process exits or closes its output. The process
/// is killed and reaped when the exchange ends, and with the caller if the
/// caller is dropped.
#[expect(
    clippy::disallowed_types,
    reason = "This bounded exchange owns its ACP reader child."
)]
pub async fn exchange(
    program: &std::ffi::OsStr,
    args: &[OsString],
    environment: &[(OsString, OsString)],
    cwd: &Path,
    requests: &[(&str, serde_json::Value)],
    label: &'static str,
) -> core::Result<Vec<serde_json::Value>> {
    use tokio::io::AsyncBufReadExt;
    let failure = |what: &str| {
        core::Error::new(
            ErrorCode::NativeReadback,
            format!("{label} ACP {what} could not be read"),
        )
    };
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement starts the owned ACP reader child."
    )]
    let mut command = tokio::process::Command::new(program);
    #[cfg(windows)]
    crate::native_cli::hide_console(&mut command);
    command
        .args(args)
        .current_dir(cwd)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|_| failure("reader"))?;
    let mut stdin = child.stdin.take().ok_or_else(|| failure("reader"))?;
    let stdout = child.stdout.take().ok_or_else(|| failure("reader"))?;
    let mut lines =
        tokio::io::BufReader::new(stdout.take(ACP_PROBE_OUTPUT_LIMIT as u64 * 16)).lines();
    let initialize = serde_json::json!({
        "protocolVersion": 1,
        "clientCapabilities": {
            "fs": {"readTextFile": false, "writeTextFile": false},
            "terminal": false,
        },
        "clientInfo": {"name": "eliot-reader", "version": env!("CARGO_PKG_VERSION")},
    });
    let work = async {
        let mut results = Vec::with_capacity(requests.len());
        let all = std::iter::once(("initialize", &initialize))
            .chain(requests.iter().map(|(method, params)| (*method, params)));
        for (id, (method, params)) in all.enumerate() {
            let mut frame = serde_json::to_vec(&serde_json::json!({
                "jsonrpc": "2.0", "id": id, "method": method, "params": params,
            }))
            .map_err(|_| failure(method))?;
            frame.push(b'\n');
            stdin.write_all(&frame).await.map_err(|_| failure(method))?;
            stdin.flush().await.map_err(|_| failure(method))?;
            loop {
                let line = lines
                    .next_line()
                    .await
                    .map_err(|_| failure(method))?
                    .ok_or_else(|| failure(method))?;
                if line.len() > ACP_PROBE_OUTPUT_LIMIT * 16 {
                    return Err(failure(method));
                }
                let Ok(reply) = serde_json::from_str::<serde_json::Value>(&line) else {
                    continue;
                };
                if reply.get("id") != Some(&serde_json::json!(id)) || reply.get("method").is_some()
                {
                    continue;
                }
                let result = reply
                    .get("result")
                    .cloned()
                    .ok_or_else(|| failure(method))?;
                if id == 0 {
                    let init = serde_json::from_value::<super::InitializeResult>(result)
                        .map_err(|_| failure(method))?;
                    if init.protocol_version != 1 {
                        return Err(failure(method));
                    }
                } else {
                    results.push(result);
                }
                break;
            }
        }
        Ok(results)
    };
    let outcome = work.await;
    drop(stdin);
    kill_and_reap_probe(&mut child).await;
    outcome
}

/// One dedicated ACP reader. It does not attach to a conversation or send prompts.
pub struct Reader(super::native::AcpProcess);

pub async fn connect(
    launch: crate::native_transport::NativeLaunch,
    policy: core::SecretPolicy,
    until: tokio::time::Instant,
) -> core::Result<Reader> {
    let mut process = super::native::AcpProcess::spawn(launch, policy).await?;
    let mut frames = process.take_frames()?;
    tokio::spawn(async move { while frames.recv().await.is_some() {} });
    let reader = Reader(process);
    let init = reader
        .call(
            "initialize",
            serde_json::json!({"protocolVersion":1,"clientCapabilities":{}}),
            until,
        )
        .await?;
    if init["protocolVersion"] != 1
        || !init
            .pointer("/agentCapabilities/sessionCapabilities/list")
            .is_some_and(serde_json::Value::is_object)
    {
        return Err(core::Error::new(
            ErrorCode::Unsupported,
            "ACP session inventory unavailable",
        ));
    }
    Ok(reader)
}
impl Reader {
    pub async fn call(
        &self,
        method: &str,
        params: serde_json::Value,
        deadline: tokio::time::Instant,
    ) -> core::Result<serde_json::Value> {
        self.0.client().call(method, params, deadline).await
    }
    pub async fn close(&mut self, deadline: tokio::time::Instant) -> core::Result<()> {
        self.0.close_gracefully(deadline).await?;
        self.0.drain_output(deadline).await
    }
}

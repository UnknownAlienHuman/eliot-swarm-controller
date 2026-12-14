//! Bounded ACP `initialize` probe that negotiates a pinned executable's Task
//! route capabilities without creating or loading a session. The probe never
//! reads native credential stores.

use std::{
    ffi::OsString,
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};

use eliot_core as core;
use eliot_core::{
    ErrorCode,
    api::{RouteExecutableIdentity, TaskRouteCapability},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::install::linux_file_revision;

/// Output bound for each probe stream.
const ACP_PROBE_OUTPUT_LIMIT: usize = 64 * 1024;

#[expect(
    clippy::disallowed_types,
    reason = "This bounded probe owns the selected ACP child."
)]
pub async fn task_route_capabilities(
    executable: RouteExecutableIdentity,
    args: &[OsString],
    environment: &[&str],
    deadline: Instant,
    label: &'static str,
) -> core::Result<Vec<TaskRouteCapability>> {
    let task_route_probe_error = || task_route_probe_error(label);
    if Instant::now() >= deadline || !route_executable_matches(&executable) {
        return Err(task_route_probe_error());
    }

    let request = serde_json::to_vec(&serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientCapabilities": {
                "fs": {"readTextFile": false, "writeTextFile": false},
                "terminal": false,
                "auth": {"terminal": false}
            },
            "clientInfo": {"name": "eliot-route-doctor", "version": env!("CARGO_PKG_VERSION")}
        }
    }))
    .map_err(|_| task_route_probe_error())?;

    #[expect(
        clippy::disallowed_methods,
        reason = "This statement starts the owned ACP capability probe."
    )]
    let mut command = tokio::process::Command::new(&executable.path);
    #[cfg(windows)]
    crate::native_cli::hide_console(&mut command);
    command
        .args(args)
        .current_dir(std::env::temp_dir())
        .env_clear()
        .envs(
            environment
                .iter()
                .filter_map(|name| std::env::var_os(name).map(|value| (*name, value))),
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|_| task_route_probe_error())?;
    let stdin = child.stdin.take().ok_or_else(task_route_probe_error)?;
    let stdout = child.stdout.take().ok_or_else(task_route_probe_error)?;
    let stderr = child.stderr.take().ok_or_else(task_route_probe_error)?;
    let mut request = request;
    request.push(b'\n');

    let exchange = async {
        let write = async move {
            let mut stdin = stdin;
            stdin.write_all(&request).await
        };
        let read_stdout = async move {
            let mut limited = stdout.take((ACP_PROBE_OUTPUT_LIMIT + 1) as u64);
            let mut bytes = Vec::new();
            limited.read_to_end(&mut bytes).await.map(|_| bytes)
        };
        let read_stderr = async move {
            let mut limited = stderr.take((ACP_PROBE_OUTPUT_LIMIT + 1) as u64);
            let mut bytes = Vec::new();
            limited.read_to_end(&mut bytes).await.map(|_| bytes)
        };
        tokio::join!(write, read_stdout, read_stderr, child.wait())
    };
    let (write_result, stdout_result, stderr_result, status) =
        match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), exchange).await {
            Ok(result) => result,
            Err(_) => {
                kill_and_reap_probe(&mut child).await;
                return Err(task_route_probe_error());
            }
        };
    let stdout = stdout_result.map_err(|_| task_route_probe_error())?;
    let _stderr = stderr_result.map_err(|_| task_route_probe_error())?;
    if write_result.is_err()
        || stdout.len() > ACP_PROBE_OUTPUT_LIMIT
        || _stderr.len() > ACP_PROBE_OUTPUT_LIMIT
        || !status.map_err(|_| task_route_probe_error())?.success()
        || !route_executable_matches(&executable)
    {
        return Err(task_route_probe_error());
    }

    let initialize = stdout
        .split(|byte| *byte == b'\n')
        .filter_map(|line| serde_json::from_slice::<serde_json::Value>(line).ok())
        .find(|frame| frame.get("id") == Some(&serde_json::json!(1)))
        .and_then(|frame| frame.get("result").cloned())
        .and_then(|result| serde_json::from_value::<super::InitializeResult>(result).ok())
        .ok_or_else(task_route_probe_error)?;
    if initialize.protocol_version != 1 {
        return Err(task_route_probe_error());
    }

    let mut capabilities = vec![
        TaskRouteCapability::StartWithExplicitEnvironment,
        TaskRouteCapability::StructuredTurnCompletion,
        TaskRouteCapability::Stop,
    ];
    if initialize.supports_load() {
        capabilities.extend([
            TaskRouteCapability::ReadSessionById,
            TaskRouteCapability::ResumeSessionById,
        ]);
    }
    Ok(capabilities)
}

async fn kill_and_reap_probe(child: &mut tokio::process::Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}

fn route_executable_matches(executable: &RouteExecutableIdentity) -> bool {
    let path = Path::new(&executable.path);
    let Ok(metadata) = path.metadata() else {
        return false;
    };
    let Ok(modified) = metadata.modified() else {
        return false;
    };
    let Ok(modified) = modified.duration_since(std::time::UNIX_EPOCH) else {
        return false;
    };
    path.is_absolute()
        && metadata.is_file()
        && metadata.len() == executable.size
        && (modified.as_secs(), modified.subsec_nanos()) == executable.modified
        && linux_file_revision(&metadata) == executable.linux_file_revision
}

fn task_route_probe_error(label: &str) -> core::Error {
    core::Error::new(
        ErrorCode::NativeReadback,
        format!("{label} ACP task capability negotiation could not be verified"),
    )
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

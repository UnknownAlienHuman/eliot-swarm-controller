use super::super::support::{Failure, print_value};
use super::{canonical_data_dir, canonical_path, io_failure};
use serde_json::Value;
use std::path::{Path, PathBuf};
mod scheduler;

pub(crate) async fn install(
    data_dir: &Path,
    json_output: bool,
    dry_run: bool,
) -> Result<u8, Failure> {
    let (root, executable, arguments) = canonical_action(data_dir, !dry_run)?;
    let result = scheduler::run(root, Some((executable, arguments)), dry_run).await?;
    report_result(&result, json_output);
    Ok(0)
}

pub(crate) async fn uninstall(
    data_dir: &Path,
    json_output: bool,
    dry_run: bool,
) -> Result<u8, Failure> {
    let root = uninstall_data_root(data_dir)?;
    let result = scheduler::run(root, None, dry_run).await?;
    report_result(&result, json_output);
    Ok(0)
}

fn uninstall_data_root(data_dir: &Path) -> Result<PathBuf, Failure> {
    canonical_data_dir(data_dir, false, true, |error| {
        Failure::new(
            1,
            format!(
                "cannot validate the private data directory for autostart: {} ({})",
                error.message, error.code
            ),
        )
    })
}

fn canonical_action(
    data_dir: &Path,
    create_data_dir: bool,
) -> Result<(PathBuf, PathBuf, String), Failure> {
    let root = canonical_data_dir(data_dir, create_data_dir, true, data_dir_failure)?;
    let current_executable =
        std::env::current_exe().map_err(|error| io_failure("locate Swarm executable", error))?;
    let executable = canonical_path(&current_executable, "Swarm executable")?;
    if !executable.is_file() {
        return Err(Failure::new(
            1,
            "the current Swarm executable is unavailable",
        ));
    }
    let arguments = daemon_arguments(&executable, &root)?;
    let console_host = conhost_executable()?;
    Ok((root, console_host, arguments))
}

fn conhost_executable() -> Result<PathBuf, Failure> {
    let system_root = std::env::var_os("SystemRoot")
        .or_else(|| std::env::var_os("WINDIR"))
        .ok_or_else(|| Failure::new(1, "Windows system directory is unavailable"))?;
    let executable = PathBuf::from(system_root)
        .join("System32")
        .join("conhost.exe");
    let executable = canonical_path(&executable, "Windows console host")?;
    if !executable.is_file() {
        return Err(Failure::new(1, "Windows console host is unavailable"));
    }
    Ok(executable)
}

fn data_dir_failure(error: eliot_core::Error) -> Failure {
    Failure::new(
        1,
        format!(
            "cannot open the private data directory for autostart: {} ({})",
            error.message, error.code
        ),
    )
}

pub(super) fn validate_path(path: &Path, label: &str) -> Result<PathBuf, Failure> {
    if !path.is_absolute() {
        return Err(Failure::new(2, format!("{label} must be an absolute path")));
    }
    let text = path.to_str().ok_or_else(|| {
        Failure::new(
            2,
            format!("{label} cannot be represented losslessly for Task Scheduler"),
        )
    })?;
    if text.chars().any(char::is_control) {
        return Err(Failure::new(
            2,
            format!("{label} contains unsupported control characters"),
        ));
    }
    if text.contains('%') {
        return Err(Failure::new(
            2,
            format!("{label} contains a percent sign that Task Scheduler could expand"),
        ));
    }
    Ok(path.to_path_buf())
}

fn daemon_arguments(executable: &Path, root: &Path) -> Result<String, Failure> {
    let executable = executable.to_str().ok_or_else(|| {
        Failure::new(
            2,
            "Swarm executable cannot be represented losslessly for Task Scheduler",
        )
    })?;
    let root = root.to_str().ok_or_else(|| {
        Failure::new(
            2,
            "data directory cannot be represented losslessly for Task Scheduler",
        )
    })?;
    let arguments = [
        "--headless",
        executable,
        "--data-dir",
        root,
        "daemon",
        "run-scheduled-daemon",
    ]
    .iter()
    .map(|argument| quote_windows_argument(argument))
    .collect::<Vec<_>>()
    .join(" ");
    if arguments.encode_utf16().count() >= 32_767 {
        return Err(Failure::new(
            2,
            "daemon arguments exceed the Windows process limit",
        ));
    }
    Ok(arguments)
}

fn quote_windows_argument(argument: &str) -> String {
    let mut output = String::from("\"");
    let mut backslashes = 0usize;
    for character in argument.chars() {
        if character == '\\' {
            backslashes += 1;
            continue;
        }
        if character == '"' {
            output.extend(std::iter::repeat_n('\\', backslashes * 2 + 1));
            output.push('"');
        } else {
            output.extend(std::iter::repeat_n('\\', backslashes));
            output.push(character);
        }
        backslashes = 0;
    }
    output.extend(std::iter::repeat_n('\\', backslashes * 2));
    output.push('"');
    output
}

fn report_result(result: &Value, json_output: bool) {
    if json_output {
        print_value(result, true);
        return;
    }
    let state = result
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let task = result
        .get("task")
        .and_then(Value::as_str)
        .unwrap_or("<unknown>");
    match state {
        "dry_run" => {
            let operation = result
                .get("operation")
                .and_then(Value::as_str)
                .unwrap_or("autostart");
            let task = result
                .get("task")
                .and_then(Value::as_str)
                .unwrap_or("<unknown>");
            let would = result
                .get("would")
                .and_then(Value::as_str)
                .unwrap_or("review the verified task");
            outln!(
                "dry run: would {operation} Task Scheduler task {task} ({would}); no OS mutations performed"
            );
            if let Some(xml) = result.get("task_xml").and_then(Value::as_str) {
                outln!("{xml}");
            }
        }
        "installed" => {
            let limit = eliot_daemon::crash::DAEMON_RESTART_LIMIT;
            outln!(
                "installed current-user logon task {task}; Task Scheduler retries up to {} action-start failures at {}-second intervals, and the action stops daemon restarts after {} starts within {} seconds",
                limit.burst.saturating_sub(1),
                limit.retry_delay().as_secs(),
                limit.burst,
                limit.interval.as_secs(),
            )
        }
        "already_installed" => {
            outln!("daemon autostart already installed for the current user: {task}")
        }
        "updated" => outln!("updated verified daemon autostart task {task}"),
        "removed" => outln!("removed verified daemon autostart task {task}"),
        "not_installed" => {
            outln!("no daemon autostart task is installed for this data directory")
        }
        _ => outln!("Windows Task Scheduler returned state {state} for {task}"),
    }
}

use super::super::support::{Failure, print_value};
use super::{canonical_data_dir, canonical_path, io_failure};
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;
#[expect(
    clippy::disallowed_types,
    reason = "The scheduled action owns its supervised daemon process."
)]
use tokio::process::Command;
use tokio::time::sleep;
use windows_sys::Win32::System::Threading::{CREATE_BREAKAWAY_FROM_JOB, CREATE_NO_WINDOW};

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

pub(in crate::cli) async fn run_scheduled_daemon(data_dir: &Path) -> Result<u8, Failure> {
    use eliot_daemon::crash::{
        DAEMON_RESTART_LIMIT, DaemonRestartBudget, RestartManager, record_restart_failure,
    };

    let data = eliot_client::DataDir::open_existing(data_dir)
        .map_err(|_| Failure::new(1, "scheduled daemon data directory is unavailable"))?;
    let root = data.path().to_path_buf();

    let executable = std::env::current_exe()
        .map_err(|_| Failure::new(1, "scheduled daemon executable is unavailable"))?;
    if !executable.is_file() {
        return Err(Failure::new(
            1,
            "scheduled daemon executable is unavailable",
        ));
    }

    let pid = std::process::id();
    let supervisor_identity = eliot_client::platform::windows::open_observed_process(pid)
        .ok()
        .map(|(_, created, _, _)| {
            let birth = eliot_client::platform::windows::filetime_ticks(created);
            format!("{pid}:{birth}")
        });

    let owner_stop_before = owner_stop_stamp(&root)?;
    let mut budget = DaemonRestartBudget::default();
    loop {
        if owner_stop_changed(&root, owner_stop_before)? || another_daemon_owns_root(&root)? {
            return Ok(0);
        }
        budget.record_start();
        #[expect(
            clippy::disallowed_methods,
            reason = "The Windows scheduled action supervises the exact installed Swarm executable."
        )]
        #[expect(
            clippy::disallowed_types,
            reason = "The Windows scheduled action owns this foreground daemon child."
        )]
        let mut command = Command::new(&executable);
        // Task Scheduler can place this supervisor in a Job. The daemon's
        // pre-Store membership check refuses a child that cannot break away.
        command.creation_flags(CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB);
        const SUPERVISOR_IDENTITY: &str = "ELIOT_WINDOWS_SCHEDULED_SUPERVISOR";
        if let Some(identity) = &supervisor_identity {
            command.env(SUPERVISOR_IDENTITY, identity);
        } else {
            command.env_remove(SUPERVISOR_IDENTITY);
        }
        let child = command
            .arg("--data-dir")
            .arg(&root)
            .args(["daemon", "--foreground"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn();

        if let Ok(mut child) = child {
            let status = child.wait().await.map_err(|_| {
                Failure::new(
                    1,
                    "scheduled daemon child outcome is unknown; automatic retry stopped",
                )
            })?;
            if status.success() {
                return Ok(0);
            }
        }

        if owner_stop_changed(&root, owner_stop_before)? || another_daemon_owns_root(&root)? {
            return Ok(0);
        }
        if budget.exhausted() {
            record_restart_failure(
                &root,
                ulid::Ulid::generate(),
                RestartManager::WindowsTaskScheduler,
            )
            .map_err(|_| Failure::new(1, "could not persist daemon restart exhaustion evidence"))?;
            return Err(Failure::new(
                1,
                "Windows scheduled daemon restart limit reached; see swarm status for recovery",
            ));
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "The scheduled action waits for the shared daemon restart interval."
        )]
        sleep(DAEMON_RESTART_LIMIT.retry_delay()).await;
    }
}

fn another_daemon_owns_root(root: &Path) -> Result<bool, Failure> {
    let info = eliot_client::daemon_info(root)
        .map_err(|_| Failure::new(1, "could not verify scheduled daemon ownership"))?;
    let Some(info) = info else {
        return Ok(false);
    };
    eliot_client::daemon_alive(&info)
        .map_err(|_| Failure::new(1, "could not verify scheduled daemon ownership"))
}

fn owner_stop_stamp(root: &Path) -> Result<Option<SystemTime>, Failure> {
    match fs::metadata(root.join(eliot_client::data_dir::OWNER_STOP_FILE)) {
        Ok(metadata) => metadata
            .modified()
            .map(Some)
            .map_err(|_| Failure::new(1, "could not inspect owner stop evidence")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(Failure::new(1, "could not inspect owner stop evidence")),
    }
}

fn owner_stop_changed(root: &Path, before: Option<SystemTime>) -> Result<bool, Failure> {
    let after = owner_stop_stamp(root)?;
    Ok(after.is_some() && after != before)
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

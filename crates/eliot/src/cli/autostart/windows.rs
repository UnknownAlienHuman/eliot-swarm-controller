use super::super::support::{Failure, print_value};
use eliot_daemon::DataDir;
use serde_json::Value;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime};
#[expect(
    clippy::disallowed_types,
    reason = "Windows CLI autostart launches the owner-selected PowerShell helper."
)]
use tokio::process::Command;
use tokio::time::{sleep, timeout};
use windows_sys::Win32::System::Threading::{CREATE_BREAKAWAY_FROM_JOB, CREATE_NO_WINDOW};

const POWERSHELL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_OUTPUT_BYTES: usize = 16 * 1024;

// Fixed code only. Canonical paths and the already-quoted action arguments enter
// through the child environment, never through script interpolation.
const TASK_SCHEDULER_SCRIPT: &str = r##"
$ErrorActionPreference = 'Stop'
$restartCount = [int]$env:SWARM_AUTOSTART_RESTART_COUNT
$restartInterval = [string]$env:SWARM_AUTOSTART_RESTART_INTERVAL

function Test-TaskUser($UserId, $Sid) {
    if ([string]::Equals([string]$UserId, $Sid, [StringComparison]::OrdinalIgnoreCase)) { return $true }
    if ([string]::IsNullOrWhiteSpace($UserId)) { return $false }
    try {
        $account = [Security.Principal.NTAccount]::new([string]$UserId)
        return $account.Translate([Security.Principal.SecurityIdentifier]).Value -eq $Sid
    } catch {
        return $false
    }
}

function Test-OwnedTask($Task, $TaskName, $Description, $Sid) {
    if ($null -eq $Task) { return $false }
    $definition = $Task.Definition
    if (-not [string]::Equals([string]$Task.Name, $TaskName, [StringComparison]::Ordinal)) { return $false }
    if (-not [string]::Equals([string]$definition.RegistrationInfo.Description, $Description, [StringComparison]::Ordinal)) { return $false }
    $principal = $definition.Principal
    return ((Test-TaskUser $principal.UserId $Sid) -and [int]$principal.LogonType -eq 3 -and [int]$principal.RunLevel -eq 0)
}

function Test-ExpectedTask($Task, $TaskName, $Description, $Sid, $Executable, $Arguments) {
    if (-not (Test-OwnedTask $Task $TaskName $Description $Sid) -or -not $Task.Enabled) { return $false }
    $definition = $Task.Definition
    if ($definition.Actions.Count -ne 1 -or $definition.Triggers.Count -ne 1) { return $false }

    $action = $definition.Actions.Item(1)
    if ([int]$action.Type -ne 0) { return $false }
    if (-not [string]::Equals([string]$action.Path, $Executable, [StringComparison]::OrdinalIgnoreCase)) { return $false }
    if (-not [string]::Equals([string]$action.Arguments, $Arguments, [StringComparison]::Ordinal)) { return $false }

    $trigger = $definition.Triggers.Item(1)
    if ([int]$trigger.Type -ne 9 -or -not $trigger.Enabled) { return $false }
    if (-not (Test-TaskUser $trigger.UserId $Sid)) { return $false }

    $settings = $definition.Settings
    if (-not $settings.Enabled -or -not $settings.StartWhenAvailable) { return $false }
    if ($settings.DisallowStartIfOnBatteries -or $settings.StopIfGoingOnBatteries) { return $false }
    if ([int]$settings.MultipleInstances -ne 2) { return $false }
    if ([int]$settings.RestartCount -ne $restartCount -or [string]$settings.RestartInterval -ne $restartInterval) { return $false }
    if ([string]$settings.ExecutionTimeLimit -ne 'PT0S') { return $false }
    return $true
}

function Write-Result($State, $Name) {
    [Console]::Out.WriteLine((ConvertTo-Json -Compress -InputObject @{
        state = $State
        task = $Name
        scope = 'current_user'
        trigger = 'logon'
        restart_on_failure = @{ interval_seconds = [int]$env:SWARM_AUTOSTART_RESTART_INTERVAL_SECONDS; max_restarts = $restartCount }
    }))
}

function Write-Plan($Operation, $Would, $Action, $Xml) {
    [Console]::Out.WriteLine((ConvertTo-Json -Compress -InputObject @{
        state = 'dry_run'
        operation = $Operation
        would = $Would
        task = $taskName
        description = $description
        scope = 'current_user'
        trigger = 'logon'
        restart_on_failure = @{ interval_seconds = [int]$env:SWARM_AUTOSTART_RESTART_INTERVAL_SECONDS; max_restarts = $restartCount }
        action = $Action
        task_xml = $Xml
        os_mutations = $false
    }))
}

function New-DaemonTask($Service, $Description, $Sid, $Executable, $Arguments) {
    if ([string]::IsNullOrWhiteSpace($Executable) -or -not [IO.Path]::IsPathRooted($Executable)) { throw 'canonical executable is missing' }
    if ($null -eq $Arguments) { throw 'daemon arguments are missing' }
    $definition = $Service.NewTask(0)
    $definition.RegistrationInfo.Author = 'Eliot'
    $definition.RegistrationInfo.Description = $Description
    $definition.Principal.UserId = $Sid
    $definition.Principal.LogonType = 3
    $definition.Principal.RunLevel = 0

    $trigger = $definition.Triggers.Create(9)
    $trigger.Enabled = $true
    $trigger.UserId = $Sid

    $settings = $definition.Settings
    $settings.Enabled = $true
    $settings.StartWhenAvailable = $true
    $settings.DisallowStartIfOnBatteries = $false
    $settings.StopIfGoingOnBatteries = $false
    $settings.MultipleInstances = 2
    $settings.RestartCount = $restartCount
    $settings.RestartInterval = $restartInterval
    $settings.ExecutionTimeLimit = 'PT0S'

    $action = $definition.Actions.Create(0)
    $action.Path = $Executable
    $action.Arguments = $Arguments
    return $definition
}

try {
    $taskName = $null
    $root = $env:SWARM_AUTOSTART_DATA_DIR
    $executable = $env:SWARM_AUTOSTART_EXECUTABLE
    $arguments = $env:SWARM_AUTOSTART_ARGUMENTS
    if ([string]::IsNullOrWhiteSpace($root) -or -not [IO.Path]::IsPathRooted($root)) { throw 'canonical data directory is missing' }

    $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $identityPath = $root.TrimEnd([char[]]@('\', '/')).ToUpperInvariant()
    $identity = $sid.ToUpperInvariant() + "`n" + $identityPath
    $hasher = [Security.Cryptography.SHA256]::Create()
    try {
        $digest = $hasher.ComputeHash([Text.Encoding]::UTF8.GetBytes($identity))
    } finally {
        $hasher.Dispose()
    }
    $hash = [BitConverter]::ToString($digest).Replace('-', '')
    $taskName = 'Eliot Swarm Daemon ' + $hash
    $description = 'Eliot per-user daemon autostart v1:' + $hash

    if ($env:SWARM_AUTOSTART_OPERATION -eq 'dry_run_uninstall') {
        Write-Plan 'uninstall' 'remove_owned_task_if_present' $null $null
        exit 0
    }

    $service = New-Object -ComObject 'Schedule.Service'
    $null = $service.Connect()
    if ($env:SWARM_AUTOSTART_OPERATION -eq 'dry_run_install') {
        $definition = New-DaemonTask $service $description $sid $executable $arguments
        Write-Plan 'install' 'create_or_update_owned_task' @{ path = $executable; arguments = $arguments } $definition.XmlText
        exit 0
    }
    $folder = $service.GetFolder('\')
    $task = $null
    try {
        $task = $folder.GetTask($taskName)
    } catch {
        $missing = $_.Exception.HResult -eq -2147024894 -or $_.Exception.HResult -eq -2147216625
        if (-not $missing) { throw }
    }

    if ($env:SWARM_AUTOSTART_OPERATION -eq 'install') {
        if ([string]::IsNullOrWhiteSpace($executable) -or -not [IO.Path]::IsPathRooted($executable)) { throw 'canonical executable is missing' }
        if ($null -eq $arguments) { throw 'daemon arguments are missing' }
        $registration = 2 # TASK_CREATE
        $result = 'installed'
        if ($null -ne $task) {
            if (-not (Test-OwnedTask $task $taskName $description $sid)) {
                throw 'the deterministic task name is occupied by a different task; it was not changed'
            }
            if (Test-ExpectedTask $task $taskName $description $sid $executable $arguments) {
                Write-Result 'already_installed' $taskName
                exit 0
            }
            $registration = 4 # TASK_UPDATE
            $result = 'updated'
        }

        $definition = New-DaemonTask $service $description $sid $executable $arguments
        $null = $folder.RegisterTaskDefinition($taskName, $definition, $registration, $sid, $null, 3, $null)
        $task = $folder.GetTask($taskName)
        if (-not (Test-ExpectedTask $task $taskName $description $sid $executable $arguments)) {
            throw 'Task Scheduler did not retain the exact requested task definition'
        }
        Write-Result $result $taskName
        exit 0
    }

    if ($env:SWARM_AUTOSTART_OPERATION -eq 'uninstall') {
        if ($null -eq $task) {
            Write-Result 'not_installed' $taskName
            exit 0
        }
        if (-not (Test-OwnedTask $task $taskName $description $sid)) {
            throw 'the task identity or principal differs; use Task Scheduler to review it'
        }
        $null = $folder.DeleteTask($taskName, 0)
        Write-Result 'removed' $taskName
        exit 0
    }

    throw 'unknown autostart operation'
} catch {
    $message = [string]$_.Exception.Message
    if ([string]::IsNullOrWhiteSpace($taskName)) {
        [Console]::Error.WriteLine($message)
    } else {
        [Console]::Error.WriteLine("Task Scheduler task '$taskName': $message")
    }
    exit 1
}
"##;

pub(super) async fn install(
    data_dir: &Path,
    json_output: bool,
    dry_run: bool,
) -> Result<u8, Failure> {
    let (root, executable, arguments) = canonical_action(data_dir, !dry_run)?;
    let operation = if dry_run {
        "dry_run_install"
    } else {
        "install"
    };
    let result = run_task_scheduler(operation, &root, Some((&executable, &arguments))).await?;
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

pub(super) async fn uninstall(
    data_dir: &Path,
    json_output: bool,
    dry_run: bool,
) -> Result<u8, Failure> {
    let root = uninstall_data_root(data_dir)?;
    let operation = if dry_run {
        "dry_run_uninstall"
    } else {
        "uninstall"
    };
    let result = run_task_scheduler(operation, &root, None).await?;
    report_result(&result, json_output);
    Ok(0)
}

fn uninstall_data_root(data_dir: &Path) -> Result<PathBuf, Failure> {
    match fs::symlink_metadata(data_dir) {
        Ok(_) => {
            let private_dir = eliot_client::DataDir::open_existing(data_dir).map_err(|error| {
                Failure::new(
                    1,
                    format!(
                        "cannot validate the private data directory for autostart: {} ({})",
                        error.message, error.code
                    ),
                )
            })?;
            canonical_path(private_dir.path(), "data directory")
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            canonical_missing_path(data_dir)
        }
        Err(error) => Err(io_failure("inspect the private data directory", error)),
    }
}

fn canonical_missing_path(path: &Path) -> Result<PathBuf, Failure> {
    if !path.is_absolute() {
        return Err(Failure::new(2, "data directory must be an absolute path"));
    }
    if path
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(Failure::new(
            2,
            "data directory paths may not contain parent traversal",
        ));
    }

    let mut ancestor = path.to_path_buf();
    let mut missing = Vec::new();
    loop {
        match fs::metadata(&ancestor) {
            Ok(metadata) => {
                if !metadata.is_dir() {
                    return Err(Failure::new(
                        2,
                        "the existing data-directory ancestor is not a directory",
                    ));
                }
                let mut resolved = canonical_path(&ancestor, "existing data-directory ancestor")?;
                for component in missing.iter().rev() {
                    resolved.push(component);
                }
                return validate_task_path(&resolved, "data directory");
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let name = ancestor.file_name().ok_or_else(|| {
                    Failure::new(
                        2,
                        "cannot resolve a missing data directory without an existing ancestor",
                    )
                })?;
                missing.push(name.to_os_string());
                ancestor = ancestor
                    .parent()
                    .ok_or_else(|| {
                        Failure::new(
                            2,
                            "cannot resolve a missing data directory without an existing ancestor",
                        )
                    })?
                    .to_path_buf();
            }
            Err(error) => return Err(io_failure("inspect a data-directory ancestor", error)),
        }
    }
}

fn canonical_action(
    data_dir: &Path,
    create_data_dir: bool,
) -> Result<(PathBuf, PathBuf, String), Failure> {
    let root = if create_data_dir {
        let private_dir = DataDir::open(data_dir).map_err(data_dir_failure)?;
        canonical_path(private_dir.path(), "data directory")?
    } else {
        match fs::symlink_metadata(data_dir) {
            Ok(_) => {
                let private_dir =
                    eliot_client::DataDir::open_existing(data_dir).map_err(data_dir_failure)?;
                canonical_path(private_dir.path(), "data directory")?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                canonical_missing_path(data_dir)?
            }
            Err(error) => return Err(io_failure("inspect the private data directory", error)),
        }
    };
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

fn canonical_path(path: &Path, label: &str) -> Result<PathBuf, Failure> {
    let canonical = fs::canonicalize(path)
        .map_err(|error| io_failure(&format!("canonicalize {label}"), error))?;
    validate_task_path(&canonical, label)
}

fn validate_task_path(path: &Path, label: &str) -> Result<PathBuf, Failure> {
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

async fn run_task_scheduler(
    operation: &str,
    root: &Path,
    action: Option<(&Path, &str)>,
) -> Result<Value, Failure> {
    let limit = eliot_daemon::crash::DAEMON_RESTART_LIMIT;
    let retry_delay = limit.retry_delay();
    let restart_interval = if retry_delay.as_secs().is_multiple_of(60) {
        format!("PT{}M", retry_delay.as_secs() / 60)
    } else {
        format!("PT{}S", retry_delay.as_secs())
    };
    let powershell = powershell_executable()?;
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs a process owned by this module."
    )]
    #[expect(
        clippy::disallowed_types,
        reason = "This command invokes PowerShell for the requested autostart action."
    )]
    let mut command = Command::new(powershell);
    eliot_plugin::native_cli::hide_console(&mut command);
    command
        .args([
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            TASK_SCHEDULER_SCRIPT,
        ])
        .env("SWARM_AUTOSTART_OPERATION", operation)
        .env("SWARM_AUTOSTART_DATA_DIR", root)
        .env(
            "SWARM_AUTOSTART_RESTART_COUNT",
            limit.burst.saturating_sub(1).to_string(),
        )
        .env("SWARM_AUTOSTART_RESTART_INTERVAL", restart_interval)
        .env(
            "SWARM_AUTOSTART_RESTART_INTERVAL_SECONDS",
            retry_delay.as_secs().to_string(),
        )
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if let Some((executable, arguments)) = action {
        command
            .env("SWARM_AUTOSTART_EXECUTABLE", executable)
            .env("SWARM_AUTOSTART_ARGUMENTS", arguments);
    }
    let output = timeout(POWERSHELL_TIMEOUT, command.output())
        .await
        .map_err(|_| {
            Failure::new(
                1,
                "Windows Task Scheduler did not finish within 30 seconds; task state may be unknown",
            )
        })?
        .map_err(|error| io_failure("start the Windows Task Scheduler API", error))?;
    if output.stdout.len() > MAX_OUTPUT_BYTES || output.stderr.len() > MAX_OUTPUT_BYTES {
        return Err(Failure::new(
            1,
            "Windows Task Scheduler returned oversized output; task state may be unknown",
        ));
    }
    if !output.status.success() {
        let message = safe_output(&output.stderr);
        return Err(Failure::new(
            1,
            if message.is_empty() {
                "Windows Task Scheduler rejected the requested operation".to_owned()
            } else {
                format!("Windows Task Scheduler rejected the requested operation: {message}")
            },
        ));
    }
    serde_json::from_slice(&output.stdout)
        .map_err(|_| Failure::new(1, "Windows Task Scheduler returned an invalid result"))
}

fn powershell_executable() -> Result<PathBuf, Failure> {
    let system_root = std::env::var_os("SystemRoot")
        .or_else(|| std::env::var_os("WINDIR"))
        .ok_or_else(|| Failure::new(1, "Windows system directory is unavailable"))?;
    let executable = PathBuf::from(system_root)
        .join("System32")
        .join("WindowsPowerShell")
        .join("v1.0")
        .join("powershell.exe");
    if !executable.is_absolute() || !executable.is_file() {
        return Err(Failure::new(
            1,
            "Windows PowerShell is unavailable in the system directory",
        ));
    }
    Ok(executable)
}

fn safe_output(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .take(400)
        .collect::<String>()
        .trim()
        .to_owned()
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

fn io_failure(action: &str, error: std::io::Error) -> Failure {
    Failure::new(1, format!("{action}: {error}"))
}

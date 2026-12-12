use eliot_core::{Error, ErrorCode, Result};
use std::path::Path;
#[cfg(windows)]
pub(super) fn start(
    executable: &Path,
    directory: &Path,
    args: &[&std::ffi::OsStr],
    hidden: bool,
    home: Option<&Path>,
) -> Result<u32> {
    const WMI_START: &str = r#"
$ErrorActionPreference = 'Stop'
[Console]::InputEncoding = [System.Text.Encoding]::UTF8
$request = [Console]::In.ReadToEnd() | ConvertFrom-Json
$startup = New-CimInstance -ClassName Win32_ProcessStartup -ClientOnly -Property @{
    ShowWindow = [uint16]$request.show_window
    EnvironmentVariables = [string[]]$request.environment
}
$created = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -OperationTimeoutSec 15 -Arguments @{
    CommandLine = [string]$request.command_line
    CurrentDirectory = [string]$request.directory
    ProcessStartupInformation = $startup
}
if ($created.ReturnValue -ne 0) {
    [Console]::Error.WriteLine([string]$created.ReturnValue)
    exit 1
}
[Console]::Out.WriteLine([string]$created.ProcessId)
"#;
    let executable = eliot_core::display_path(executable.to_str().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "release binary path contains invalid Unicode",
        )
    })?);
    let executable = Path::new(&executable);
    let mut argv = vec![executable.as_os_str()];
    argv.extend_from_slice(args);
    let mut line = eliot_client::platform::windows::windows_command_line(&argv)?;
    line.pop();
    let line = String::from_utf16(&line).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "release command contains invalid Unicode",
        )
    })?;
    let mut environment: Vec<_> = std::env::vars_os()
        .filter_map(|(name, value)| {
            let name = name.into_string().ok()?;
            // A managed Agent's Swarm environment belongs to its issuing daemon.
            (!name.to_ascii_uppercase().starts_with("ELIOT_"))
                .then(|| format!("{name}={}", value.to_string_lossy()))
        })
        .collect();
    if let Some(home) = home {
        environment.push(format!("ELIOT_HOME={}", home.display()));
    }
    let request = serde_json::json!({
        "command_line": line,
        "directory": directory,
        "show_window": if hidden { 0 } else { 7 },
        "environment": environment,
    });
    let output = powershell(WMI_START, &request)?;
    if !output.status.success() {
        let code = String::from_utf8_lossy(&output.stderr)
            .trim()
            .parse::<u32>();
        let detail = code.map_or_else(|_| String::new(), |code| format!(" (WMI result {code})"));
        return Err(Error::new(
            ErrorCode::PlatformIo,
            format!("WMI could not start the release process{detail}"),
        ));
    }
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse::<u32>()
        .ok()
        .filter(|pid| *pid != 0)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessIdentity,
                "WMI did not return a process ID",
            )
        })
}

#[cfg(windows)]
#[expect(
    clippy::disallowed_types,
    reason = "This Windows operator helper owns the PowerShell child command."
)]
fn powershell(script: &str, request: &impl serde::Serialize) -> Result<std::process::Output> {
    use std::io::Write;
    use std::os::windows::process::CommandExt;
    use std::process::{Command, Stdio};

    let request = serde_json::to_vec(request).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "operator process request could not be encoded",
        )
    })?;
    let system_root = std::env::var_os("SystemRoot").ok_or_else(|| {
        Error::new(
            ErrorCode::PlatformIo,
            "Windows system directory is unavailable",
        )
    })?;
    let powershell =
        Path::new(&system_root).join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs a process owned by this module."
    )]
    let mut helper = Command::new(powershell)
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| Error::new(ErrorCode::PlatformIo, format!("start WMI helper: {error}")))?;
    let sent = helper
        .stdin
        .take()
        .expect("WMI helper has piped stdin")
        .write_all(&request);
    let output = helper.wait_with_output().map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("wait for WMI launch: {error}"),
        )
    })?;
    sent.map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("write WMI launch request: {error}"),
        )
    })?;
    Ok(output)
}

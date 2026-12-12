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
    throw 'qualification donor allows dry-run modes only'
} catch {
    [Console]::Error.WriteLine($_.Exception.Message)
    exit 1
}

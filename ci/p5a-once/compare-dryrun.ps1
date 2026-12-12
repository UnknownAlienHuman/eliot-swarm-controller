param(
    [Parameter(Mandatory=$true)][string]$Swarm,
    [Parameter(Mandatory=$true)][string]$Donor
)
$ErrorActionPreference = 'Stop'
if ($env:GITHUB_ACTIONS -ne 'true' -or $env:RUNNER_ENVIRONMENT -ne 'github-hosted' -or $env:RUNNER_OS -ne 'Windows') {
    throw 'P5a dry-run qualification requires an ephemeral GitHub-hosted Windows runner'
}
$donorFile = (Get-Item -LiteralPath $Donor).FullName
if ((Get-FileHash -LiteralPath $donorFile -Algorithm SHA256).Hash -ne '596a5242cbf125e23a22243dff50a64cfd363957d288811ebb8c7cd70e342446') {
    throw 'Frozen dry-run donor bytes differ'
}
$exe = (Get-Item -LiteralPath $Swarm).FullName
$ps = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
if (-not $sid -or (Get-Service -Name Schedule).Status -ne 'Running') {
    throw 'Current user or Scheduler service is unavailable'
}
$temp = Get-Item -LiteralPath $env:RUNNER_TEMP
if (-not $temp.PSIsContainer -or ($temp.Attributes -band [IO.FileAttributes]::ReparsePoint) -or $temp.FullName -notmatch '^[A-Za-z]:\\') {
    throw 'RUNNER_TEMP must be an existing ordinary local directory'
}
$service = New-Object -ComObject 'Schedule.Service'
$service.Connect()
$folder = $service.GetFolder('\')
function Assert-TaskAbsent([string]$Task) {
    try {
        $null = $folder.GetTask($Task)
        throw 'Expected exact fixture name to be absent'
    } catch {
        $errno = $_.Exception.HResult
        if ($errno -ne -2147024894 -and $_.Exception.InnerException.HResult -ne -2147024894) {
            throw
        }
    }
}
function Assert-Equal($Actual, $Expected, [string]$Label) {
    if (-not [string]::Equals([string]$Actual, [string]$Expected, [StringComparison]::Ordinal)) {
        throw "P5a semantic mismatch: $Label"
    }
}
function Xml-Fields([string]$Text) {
    if (-not $Text -or $Text.Length -gt 16384 -or $Text.Contains('<!DOCTYPE')) {
        throw 'Invalid Task Scheduler dry-run XML'
    }
    $xml = [xml]$Text
    $ns = [Xml.XmlNamespaceManager]::new($xml.NameTable)
    $ns.AddNamespace('t','http://schemas.microsoft.com/windows/2004/02/mit/task')
    $paths = @(
        'RegistrationInfo/Author','RegistrationInfo/Description',
        'Principals/Principal/UserId','Principals/Principal/LogonType','Principals/Principal/RunLevel',
        'Triggers/LogonTrigger/UserId','Triggers/LogonTrigger/Enabled',
        'Actions/Exec/Command','Actions/Exec/Arguments',
        'Settings/Enabled','Settings/StartWhenAvailable','Settings/DisallowStartIfOnBatteries',
        'Settings/StopIfGoingOnBatteries','Settings/MultipleInstancesPolicy',
        'Settings/RestartOnFailure/Interval','Settings/RestartOnFailure/Count','Settings/ExecutionTimeLimit'
    )
    if ($xml.SelectNodes('/t:Task/t:Triggers/*',$ns).Count -ne 1 -or $xml.SelectNodes('/t:Task/t:Actions/*',$ns).Count -ne 1) {
        throw 'Expected exactly one logon trigger and one executable action'
    }
    $fields = [ordered]@{}
    foreach ($key in $paths) {
        $xpath = '/t:Task/t:' + ($key -replace '/', '/t:')
        $node = $xml.SelectSingleNode($xpath,$ns)
        $fields[$key] = if ($null -eq $node) {
            '(default)'
        } elseif ($key -in @('Settings/RestartOnFailure/Interval','Settings/ExecutionTimeLimit')) {
            [Xml.XmlConvert]::ToTimeSpan($node.InnerText).Ticks
        } else { $node.InnerText }
    }
    return $fields
}
function Assert-Plan($Plan, [string]$Mode, [string]$Task, [string]$Description) {
    Assert-Equal $Plan.state 'dry_run' "$Mode state"
    Assert-Equal $Plan.operation $Mode "$Mode operation"
    Assert-Equal $Plan.task $Task "$Mode name"
    Assert-Equal $Plan.description $Description "$Mode marker"
    Assert-Equal $Plan.scope 'current_user' "$Mode scope"
    Assert-Equal $Plan.trigger 'logon' "$Mode trigger"
    if ($Plan.os_mutations -isnot [bool] -or $Plan.os_mutations) { throw 'dry-run did not attest no mutations' }
}
function Native-Plan([string]$Mode, [string]$Path) {
    $json = & $exe --json --data-dir $Path daemon $Mode --dry-run
    if ($LASTEXITCODE -ne 0) { throw "Native $Mode dry-run failed" }
    return ($json | Out-String | ConvertFrom-Json)
}
function Legacy-Plan([string]$Mode) {
    $env:SWARM_AUTOSTART_OPERATION = "dry_run_$Mode"
    $json = & $ps -NoLogo -NoProfile -NonInteractive -File $donorFile
    if ($LASTEXITCODE -ne 0) { throw "Frozen legacy $Mode dry-run failed" }
    return ($json | Out-String | ConvertFrom-Json)
}

# Suffixes are owned by this invocation, absent in both filesystem and Scheduler.
$nonce = [Guid]::NewGuid().ToString('N')
$cases = @("SwarmP5a-$nonce-Mixed", ("SwarmP5a-$nonce-Mi" + [char]0x00e9 + '-' + [char]0x044f))
$envVars = @('SWARM_AUTOSTART_OPERATION','SWARM_AUTOSTART_DATA_DIR',
    'SWARM_AUTOSTART_EXECUTABLE','SWARM_AUTOSTART_ARGUMENTS','SWARM_AUTOSTART_RESTART_COUNT',
    'SWARM_AUTOSTART_RESTART_INTERVAL','SWARM_AUTOSTART_RESTART_INTERVAL_SECONDS')
$saved = @{}
foreach ($item in $envVars) { $saved[$item] = [Environment]::GetEnvironmentVariable($item, 'Process') }
try {
    foreach ($leaf in $cases) {
        $path = Join-Path $temp.FullName $leaf
        if (Test-Path -LiteralPath $path) { throw 'Fixture data root already exists' }
        $canonical = '\\?\' + [IO.Path]::GetFullPath($path)
        $identity = "$($sid.ToUpperInvariant())" + [char]10 + $canonical.ToUpperInvariant()
        $sha = [Security.Cryptography.SHA256]::Create()
        try {
            $digest = [BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($identity))).Replace('-','')
        } finally { $sha.Dispose() }
        $task = "Eliot Swarm Daemon $digest"
        $marker = "Eliot per-user daemon autostart v1:$digest"
        Assert-TaskAbsent $task
        $install = Native-Plan 'install' $path
        $uninstall = Native-Plan 'uninstall' $path
        Assert-Plan $install 'install' $task $marker
        Assert-Plan $uninstall 'uninstall' $task $marker
        if ($uninstall.action -or $uninstall.task_xml) { throw 'Native uninstall unexpectedly returned a launch definition' }
        Assert-Equal $install.would 'create_or_update_owned_task' 'install intent'
        Assert-Equal $uninstall.would 'remove_owned_task_if_present' 'uninstall intent'
        $expectedHost = '\\?\' + [IO.Path]::GetFullPath((Join-Path $env:SystemRoot 'System32\conhost.exe'))
        $expectedExe = '\\?\' + $exe
        $expectedArgs = '"--headless" "' + $expectedExe + '" "--data-dir" "' + $canonical + '" "daemon" "run-scheduled-daemon"'
        if (-not [string]::Equals($install.action.path, $expectedHost, [StringComparison]::OrdinalIgnoreCase)) { throw 'Native dry-run points to an unexpected action executable' }
        if (-not [string]::Equals($install.action.arguments, $expectedArgs, [StringComparison]::OrdinalIgnoreCase)) { throw 'Native dry-run arguments differ from canonical fixture input' }
        $env:SWARM_AUTOSTART_DATA_DIR = $canonical
        $env:SWARM_AUTOSTART_EXECUTABLE = $install.action.path
        $env:SWARM_AUTOSTART_ARGUMENTS = $install.action.arguments
        $env:SWARM_AUTOSTART_RESTART_COUNT = [string]$install.restart_on_failure.max_restarts
        $env:SWARM_AUTOSTART_RESTART_INTERVAL_SECONDS = [string]$install.restart_on_failure.interval_seconds
        Assert-Equal $install.restart_on_failure.interval_seconds 60 'legacy supervisor retry seconds'
        Assert-Equal $install.restart_on_failure.max_restarts 3 'legacy supervisor max restarts'
        $seconds = [int]$install.restart_on_failure.interval_seconds
        $env:SWARM_AUTOSTART_RESTART_INTERVAL = if ($seconds % 60 -eq 0) {
            'PT' + [int]($seconds / 60) + 'M'
        } else { 'PT' + $seconds + 'S' }
        $legacyInstall = Legacy-Plan 'install'
        $legacyUninstall = Legacy-Plan 'uninstall'
        Assert-Plan $legacyInstall 'install' $task $marker
        Assert-Plan $legacyUninstall 'uninstall' $task $marker
        Assert-Equal $legacyInstall.would $install.would 'legacy install intent'
        Assert-Equal $legacyUninstall.would $uninstall.would 'legacy uninstall intent'
        if ($legacyUninstall.action -or $legacyUninstall.task_xml) { throw 'Legacy uninstall unexpectedly returned a launch definition' }
        $newXml = Xml-Fields $install.task_xml
        $oldXml = Xml-Fields $legacyInstall.task_xml
        foreach ($key in $newXml.Keys) { Assert-Equal $newXml[$key] $oldXml[$key] "XML $key" }
        Assert-TaskAbsent $task
        if (Test-Path -LiteralPath $path) { throw 'Dry run created the fixture data root' }
    }
    Write-Output 'P5a dry-run: native and frozen legacy agree for two absent roots; planned definitions match and both names/roots remain absent.'
} finally {
    foreach ($item in $envVars) { [Environment]::SetEnvironmentVariable($item, $saved[$item], 'Process') }
}

$ErrorActionPreference = 'Stop'
$swarm = (Resolve-Path 'target/debug/swarm.exe').Path
$root = Join-Path $env:RUNNER_TEMP ("watchdog-" + [guid]::NewGuid().ToString('N'))
$info = Join-Path $root 'daemon.json'
$traceRoot = Join-Path $env:RUNNER_TEMP ("watchdog-trace-" + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $traceRoot | Out-Null
function Wait-Daemon([int]$Previous) {
    $until = [DateTime]::UtcNow.AddSeconds(40)
    $lastStatus = 'daemon.json not observed'
    do {
        if (Test-Path $info) {
            try {
                $record = Get-Content -LiteralPath $info -Raw | ConvertFrom-Json
                if ($record.pid -ne $Previous -and (Get-Process -Id $record.pid -ErrorAction SilentlyContinue)) {
                    $statusOutput = & $swarm --data-dir $root --json status 2>&1
                    if ($LASTEXITCODE -eq 0) { return [int]$record.pid }
                    $lastStatus = "status exit=${LASTEXITCODE}: $statusOutput"
                }
            } catch { $lastStatus = $_.Exception.Message }
        }
        Start-Sleep -Milliseconds 250
    } while ([DateTime]::UtcNow -lt $until)
    throw "No ready daemon other than $Previous at ${root}: $lastStatus"
}
function Foreground-Children {
    @(Get-CimInstance Win32_Process -Filter "Name = 'swarm.exe'" |
      Where-Object { $_.CommandLine -and $_.CommandLine.Contains($root) -and
          $_.CommandLine -match 'daemon\s+--foreground' })
}
$direct = $null
$supervisor = $null
try {
    $direct = Start-Process $swarm -ArgumentList @('--data-dir', ('"' + $root + '"'), 'daemon', '--foreground') -RedirectStandardOutput (Join-Path $traceRoot 'direct.out') -RedirectStandardError (Join-Path $traceRoot 'direct.err') -PassThru
    $baseline = Wait-Daemon 0
    if ($baseline -ne $direct.Id) { throw 'Direct baseline not observed' }
    & $swarm --data-dir $root daemon stop
    if ($LASTEXITCODE -ne 0 -or -not $direct.WaitForExit(20000)) { throw 'Direct Stop did not settle' }

    $env:SWARM_STAGE_WATCHDOG_ARMABLE = '1'
    $supervisor = Start-Process $swarm -ArgumentList @('--data-dir', ('"' + $root + '"'), 'daemon', 'run-scheduled-daemon') -RedirectStandardOutput (Join-Path $traceRoot 'supervisor.out') -RedirectStandardError (Join-Path $traceRoot 'supervisor.err') -PassThru
    Remove-Item Env:SWARM_STAGE_WATCHDOG_ARMABLE
    $before = Wait-Daemon $baseline
    $initial = Get-CimInstance Win32_Process -Filter "ProcessId=$before"
    if ($initial.ParentProcessId -ne $supervisor.Id) { throw 'Initial daemon is not the scheduled supervisor child' }
    Write-Host "Verified scheduled supervisor $($supervisor.Id), initial child $before"
    Set-Content -LiteralPath (Join-Path $root 'stage-arm') -Value 'arm'
    $replacement = 0
    $until = [DateTime]::UtcNow.AddSeconds(110)
    do {
        $owners = @(Foreground-Children | Where-Object ProcessId -ne $before)
        if ($owners.Count -gt 1 -or @($owners | Where-Object ParentProcessId -ne $supervisor.Id).Count -ne 0) {
            throw 'Unexpected replacement process: watchdog launched a second owner'
        }
        if ($owners.Count -eq 1) { $replacement = [int]$owners[0].ProcessId; break }
        Start-Sleep -Milliseconds 500
    } while ([DateTime]::UtcNow -lt $until)
    if (-not $replacement -or -not (Test-Path (Join-Path $root 'stage-fired'))) { throw 'No watchdog replacement after the armed writer stall' }
    $after = Wait-Daemon $before
    if ($after -ne $replacement -or (Get-Process -Id $before -ErrorAction SilentlyContinue)) {
        throw 'The old/scheduled process transition is not exact'
    }
    $log = Join-Path $root 'logs\daemon.log'
    if (-not (Select-String -LiteralPath $log -Pattern 'daemon.store_writer_stalled' -Quiet)) {
        throw 'No writer stall logged'
    }
    & $swarm --data-dir $root daemon stop
    if ($LASTEXITCODE -ne 0 -or -not $supervisor.WaitForExit(20000)) { throw 'Owner Stop did not settle supervisor' }
    Start-Sleep -Seconds 3
    if (@(Foreground-Children).Count -ne 0) { throw 'Owner Stop restarted a daemon' }
    Write-Host "PASS: real watchdog replaced $before with supervisor child $after, then Owner Stop stayed stopped"
} finally {
    foreach ($child in @($direct, $supervisor)) {
        if ($child) {
            $child.Refresh()
            if ($child.HasExited) { Write-Host "process $($child.Id) exit=$($child.ExitCode)" }
            else { Write-Host "process $($child.Id) still live" }
        }
    }
    Get-ChildItem -LiteralPath $traceRoot -File | ForEach-Object {
        Write-Host $_.Name
        Get-Content -LiteralPath $_.FullName -Tail 30 | ForEach-Object { Write-Host $_ }
    }
    if ($supervisor -and -not $supervisor.HasExited) { Stop-Process -Id $supervisor.Id -Force -ErrorAction SilentlyContinue }
    if ($direct -and -not $direct.HasExited) { Stop-Process -Id $direct.Id -Force -ErrorAction SilentlyContinue }
    Foreground-Children | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    if (Test-Path (Join-Path $root 'logs\daemon.log')) {
        Select-String -LiteralPath (Join-Path $root 'logs\daemon.log') -Pattern 'store_writer_stall|nested_job|daemon.ready' |
            Select-Object -Last 18 | ForEach-Object { Write-Host $_.Line }
    }
}